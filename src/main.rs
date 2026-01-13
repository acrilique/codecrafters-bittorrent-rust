mod bencode;
mod torrent;

use bencode::decode_bencode;
use torrent::{
    calculate_piece_length, download_piece, get_peers, handshake, parse_torrent_file, peer_worker,
    setup_peer_session,
};

use clap::{Parser, Subcommand};
use sha1::{Digest, Sha1};
use std::{
    collections::{HashMap, VecDeque},
    error::Error,
    path::PathBuf,
    sync::Arc,
};
use thiserror::Error;
use tokio::sync::Mutex;

#[derive(Debug, Error)]
pub enum BitTorrentError {
    #[error("not a bencoded value")]
    ParseError,

    #[error("unexpected end of bencoded string")]
    UnexpectedEof,

    #[error("incorrectly formed torrent file")]
    MalformedTorrent,

    #[error("file I/O error: {0}")]
    Io(#[from] std::io::Error),
}

#[derive(Parser)]
#[command(version, about, author)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Decode a bencoded value and print the result
    Decode {
        /// Bencoded string of bytes
        input: String,
    },
    /// Print information of a .torrent file
    Info {
        /// Torrent file to be deserialized
        path: PathBuf,
    },
    /// Print information on the peers of a .torrent file
    Peers {
        /// Torrent file
        path: PathBuf,
    },
    /// Perform the peer handshake with a specific peer of a .torrent file
    Handshake {
        /// Torrent file
        path: PathBuf,
        /// Peer address: <ip>:<port>
        peer: String,
    },
    /// Download a torrent piece
    #[command(name = "download_piece")]
    DownloadPiece {
        /// Output file path
        #[arg(long = "output", short = 'o')]
        output: Option<PathBuf>,
        /// Torrent file
        path: PathBuf,
        /// Piece index to be downloaded
        piece_index: u32,
    },
    /// Download a torrent file
    Download {
        /// Output file path
        #[arg(long = "output", short = 'o')]
        output: Option<PathBuf>,
        /// Torrent file
        path: PathBuf,
    },
}

fn handle_decode(input: String) -> Result<(), Box<dyn Error>> {
    match decode_bencode(&mut input.as_bytes()) {
        Ok(decoded) => println!("{decoded}"),
        Err(e) => eprintln!("Error while decoding: {e}"),
    }
    Ok(())
}

fn handle_info(path: PathBuf) -> Result<(), Box<dyn Error>> {
    match parse_torrent_file(path) {
        Ok(parsed) => {
            println!(
                "Tracker URL: {}\nLength: {}\nInfo Hash: {}\nPiece Length: {}\nPiece Hashes: ",
                parsed.tracker_url,
                parsed.info.length,
                hex::encode(parsed.info_hash()),
                parsed.info.piece_length,
            );
            parsed
                .info
                .pieces
                .chunks(20)
                .for_each(|p| println!("{}", hex::encode(p)));
        }
        Err(e) => eprintln!("Error parsing torrent file: {e}"),
    }
    Ok(())
}

async fn handle_peers(path: PathBuf) -> Result<(), Box<dyn Error>> {
    let parsed = parse_torrent_file(path)?;
    let peers = get_peers(&parsed).await?;
    for peer in peers {
        println!("{}", peer);
    }
    Ok(())
}

async fn handle_handshake(path: PathBuf, peer: String) -> Result<(), Box<dyn Error>> {
    let parsed = parse_torrent_file(path)?;
    let info_hash_array: [u8; 20] = parsed
        .info_hash()
        .try_into()
        .expect("Hash must be 20 bytes");

    // We ignore the stream here because this specific command only cares about the Peer ID
    let (_stream, response) = handshake(&peer, &info_hash_array)
        .await
        .map_err(|e| -> Box<dyn Error> { e })?;

    let peer_id = &response[48..68];
    println!("Peer ID: {}", hex::encode(peer_id));

    Ok(())
}

async fn handle_download_piece(
    output: Option<PathBuf>,
    path: PathBuf,
    piece_index: u32,
) -> Result<(), Box<dyn Error>> {
    let parsed = parse_torrent_file(path)?;
    let info_hash_array: [u8; 20] = parsed
        .info_hash()
        .try_into()
        .expect("Hash must be 20 bytes");
    let num_pieces = parsed.info.pieces.chunks(20).count();
    if piece_index as usize >= num_pieces {
        return Err("Piece index out of bounds".into());
    }

    let peers = get_peers(&parsed).await?;
    if peers.is_empty() {
        return Err("No peers available from tracker".into());
    }
    let mut stream = setup_peer_session(&peers[0], &info_hash_array)
        .await
        .map_err(|e| -> Box<dyn Error> { e })?;

    // Calculate actual piece length (last piece may be smaller)
    let total_length = parsed.info.length as u64;
    let nominal_piece_length = parsed.info.piece_length as u64;
    let piece_length =
        calculate_piece_length(piece_index, num_pieces, total_length, nominal_piece_length);
    // Piece lengths are always within u32 range (typically 256KB-4MB)
    let piece_length_u32: u32 = piece_length
        .try_into()
        .expect("piece_length exceeds u32::MAX");

    let piece_data = download_piece(&mut stream, piece_index, piece_length_u32)
        .await
        .map_err(|e| -> Box<dyn Error> { e })?;

    // Verify piece hash
    let computed_hash = Sha1::digest(&piece_data);
    let expected_hash =
        &parsed.info.pieces[piece_index as usize * 20..(piece_index as usize + 1) * 20];
    if computed_hash.as_slice() != expected_hash {
        return Err(format!(
            "Piece {} hash mismatch: expected {}, got {}",
            piece_index,
            hex::encode(expected_hash),
            hex::encode(computed_hash)
        )
        .into());
    }

    if let Some(output_path) = output {
        tokio::fs::write(output_path, &piece_data).await?;
        println!("Piece {} written to file", piece_index);
    } else {
        println!(
            "Downloaded piece {} ({} bytes)",
            piece_index,
            piece_data.len()
        );
    }

    Ok(())
}

async fn handle_download(output: Option<PathBuf>, path: PathBuf) -> Result<(), Box<dyn Error>> {
    let path_display = path.display().to_string();
    let parsed = parse_torrent_file(path)?;
    let info_hash_array: [u8; 20] = parsed
        .info_hash()
        .try_into()
        .expect("Hash must be 20 bytes");
    let num_pieces = parsed.info.pieces.chunks(20).count();
    let total_length = parsed.info.length as u64;
    let nominal_piece_length = parsed.info.piece_length as u64;

    // Extract piece hashes into a Vec for shared access
    let pieces_hashes: Vec<[u8; 20]> = parsed
        .info
        .pieces
        .chunks(20)
        .filter(|chunk| chunk.len() == 20)
        .map(|chunk| {
            let mut arr = [0u8; 20];
            arr.copy_from_slice(chunk);
            arr
        })
        .collect();
    if pieces_hashes.len() != num_pieces {
        return Err("Malformed piece hashes in torrent info".into());
    }
    let pieces_hashes = Arc::new(pieces_hashes);

    let peers = get_peers(&parsed).await?;

    // Initialize work queue with all piece indices
    let work_queue: Arc<Mutex<VecDeque<u32>>> =
        Arc::new(Mutex::new((0..num_pieces as u32).collect()));

    // Shared storage for completed pieces
    let completed_pieces: Arc<Mutex<HashMap<u32, Vec<u8>>>> = Arc::new(Mutex::new(HashMap::new()));
    let completed_count: Arc<Mutex<usize>> = Arc::new(Mutex::new(0));

    // Spawn a worker for each peer
    let mut handles = Vec::new();
    for peer_addr in peers {
        let info_hash = info_hash_array;
        let pieces_hashes = Arc::clone(&pieces_hashes);
        let work_queue = Arc::clone(&work_queue);
        let completed_pieces = Arc::clone(&completed_pieces);
        let completed_count = Arc::clone(&completed_count);

        let handle = tokio::spawn(async move {
            peer_worker(
                peer_addr,
                info_hash,
                pieces_hashes,
                num_pieces,
                total_length,
                nominal_piece_length,
                work_queue,
                completed_pieces,
                completed_count,
            )
            .await
        });
        handles.push(handle);
    }

    // Wait for all workers to finish
    for handle in handles {
        if let Err(e) = handle.await {
            eprintln!("Worker error: {}", e);
        }
    }

    // Verify we got all pieces
    let completed = completed_pieces.lock().await;
    if completed.len() != num_pieces {
        return Err(format!(
            "Failed to download all pieces: got {}/{}",
            completed.len(),
            num_pieces
        )
        .into());
    }

    // Assemble the full file in order
    let mut full_data: Vec<u8> = Vec::with_capacity(total_length as usize);
    for piece_index in 0..num_pieces as u32 {
        let piece_data = completed
            .get(&piece_index)
            .ok_or_else(|| format!("Missing piece {}", piece_index))?;
        full_data.extend_from_slice(piece_data);
    }

    // Determine output path (use provided path or torrent name)
    let output_path = output.unwrap_or_else(|| PathBuf::from(&parsed.info.name));

    tokio::fs::write(&output_path, &full_data).await?;
    println!("Downloaded {} to {}.", path_display, output_path.display());

    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let cli = Cli::parse();
    match cli.command {
        Command::Decode { input } => handle_decode(input)?,
        Command::Info { path } => handle_info(path)?,
        Command::Peers { path } => handle_peers(path).await?,
        Command::Handshake { path, peer } => handle_handshake(path, peer).await?,
        Command::DownloadPiece {
            output,
            path,
            piece_index,
        } => handle_download_piece(output, path, piece_index).await?,
        Command::Download { output, path } => handle_download(output, path).await?,
    }
    Ok(())
}
