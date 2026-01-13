mod bencode;
mod magnet;
mod torrent;

use bencode::{decode_bencode, encode_bencode, BencodeValue};
use magnet::parse_magnet_uri;
use torrent::{
    calculate_piece_length, download_piece, get_peers, get_peers_from_tracker, handshake,
    parse_torrent_file, peer_worker, setup_peer_session,
};

use std::collections::BTreeMap;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use clap::{Parser, Subcommand};
use sha1::{Digest, Sha1};
use std::{collections::HashMap, error::Error, path::PathBuf, sync::Arc};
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
    /// Parse a magnet URI
    #[command(name = "magnet_parse")]
    MagnetParse {
        /// Magnet URI string
        uri: String,
    },
    /// Perform the peer handshake using a magnet URI
    #[command(name = "magnet_handshake")]
    MagnetHandshake {
        /// Magnet URI string
        uri: String,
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
            for piece_hash in &parsed.info.pieces {
                println!("{}", hex::encode(piece_hash));
            }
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
    let num_pieces = parsed.info.num_pieces();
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
    let expected_hash = &parsed.info.pieces[piece_index as usize];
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
    let num_pieces = parsed.info.num_pieces();
    let total_length = parsed.info.length as u64;
    let nominal_piece_length = parsed.info.piece_length as u64;

    let pieces_hashes = Arc::new(parsed.info.pieces.clone());

    let peers = get_peers(&parsed).await?;

    // Channel for retrying failed pieces
    let (retry_tx, mut retry_rx) = tokio::sync::mpsc::channel::<u32>(num_pieces);

    // Channel for workers to notify when they complete a piece
    let (done_tx, mut done_rx) = tokio::sync::mpsc::channel::<()>(num_pieces);

    // Create channels for each peer worker
    let mut worker_txs: Vec<tokio::sync::mpsc::Sender<u32>> = Vec::new();
    let mut handles = Vec::new();

    // Shared storage for completed pieces
    let completed_pieces: Arc<Mutex<HashMap<u32, Vec<u8>>>> = Arc::new(Mutex::new(HashMap::new()));

    // Spawn a worker for each peer
    for peer_addr in peers {
        let (work_tx, work_rx) = tokio::sync::mpsc::channel::<u32>(32);
        worker_txs.push(work_tx);

        let info_hash = info_hash_array;
        let pieces_hashes = Arc::clone(&pieces_hashes);
        let completed_pieces = Arc::clone(&completed_pieces);
        let retry_tx = retry_tx.clone();
        let done_tx = done_tx.clone();

        let handle = tokio::spawn(async move {
            peer_worker(
                peer_addr,
                info_hash,
                pieces_hashes,
                num_pieces,
                total_length,
                nominal_piece_length,
                work_rx,
                retry_tx,
                done_tx,
                completed_pieces,
            )
            .await
        });
        handles.push(handle);
    }

    // Drop the original senders so channels close when all workers are done
    drop(retry_tx);
    drop(done_tx);

    // Distribute work to peers in round-robin fashion
    let distributor_handle = tokio::spawn(async move {
        let mut worker_idx = 0;
        let num_workers = worker_txs.len();
        if num_workers == 0 {
            return Err("No workers available to distribute pieces".to_string());
        }

        // Track pieces that failed to be assigned
        let mut failed_pieces: Vec<u32> = Vec::new();

        // Send initial pieces
        for piece_index in 0..num_pieces as u32 {
            // Try to send to workers in round-robin, skip dead ones
            let mut attempts = 0;
            while attempts < num_workers {
                if worker_txs[worker_idx].send(piece_index).await.is_ok() {
                    break;
                }
                worker_idx = (worker_idx + 1) % num_workers;
                attempts += 1;
            }
            if attempts >= num_workers {
                // All workers are dead, piece cannot be assigned
                eprintln!(
                    "Warning: Piece {} could not be assigned - all workers unavailable",
                    piece_index
                );
                failed_pieces.push(piece_index);
            }
            worker_idx = (worker_idx + 1) % num_workers;
        }

        // Track completion and handle retries
        let mut completed_count = 0;
        loop {
            if completed_count >= num_pieces {
                break;
            }

            tokio::select! {
                Some(()) = done_rx.recv() => {
                    completed_count += 1;
                }
                Some(piece_index) = retry_rx.recv() => {
                    // Try to send to any available worker
                    let mut attempts = 0;
                    while attempts < num_workers {
                        if worker_txs[worker_idx].send(piece_index).await.is_ok() {
                            break;
                        }
                        worker_idx = (worker_idx + 1) % num_workers;
                        attempts += 1;
                    }
                    if attempts >= num_workers {
                        // All workers are dead, retry cannot be assigned
                        eprintln!(
                            "Warning: Retry for piece {} failed - all workers unavailable",
                            piece_index
                        );
                        failed_pieces.push(piece_index);
                    }
                    worker_idx = (worker_idx + 1) % num_workers;
                }
                else => {
                    // Both channels closed, all workers exited
                    break;
                }
            }
        }

        // Close all worker channels to signal completion
        drop(worker_txs);

        // Return error if pieces were dropped
        if !failed_pieces.is_empty() {
            return Err(format!(
                "Failed to assign {} piece(s): {:?}",
                failed_pieces.len(),
                failed_pieces
            ));
        }

        Ok(())
    });

    // Wait for distributor and all workers to finish
    match distributor_handle.await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => eprintln!("Distributor error: {}", e),
        Err(e) => eprintln!("Distributor task panicked: {}", e),
    }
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

fn handle_magnet_parse(uri: String) -> Result<(), Box<dyn Error>> {
    match parse_magnet_uri(&uri) {
        Ok(parsed) => {
            if !parsed.trackers.is_empty() {
                for tracker in parsed.trackers {
                    println!("Tracker URL: {}", tracker);
                }
            }
            println!("Info Hash: {}", parsed.info_hash);
            if let Some(name) = parsed.name {
                println!("Name: {}", name);
            }
        }
        Err(e) => eprintln!("Error parsing magnet URI: {}", e),
    }
    Ok(())
}

async fn handle_magnet_handshake(uri: String) -> Result<(), Box<dyn Error>> {
    let parsed_magnet = parse_magnet_uri(&uri)?;

    // Convert hex info_hash to bytes
    let info_hash_bytes = hex::decode(&parsed_magnet.info_hash)?;
    let info_hash_array: [u8; 20] = info_hash_bytes
        .try_into()
        .map_err(|_| "Info hash must be 20 bytes")?;

    // Get peers from tracker (use a non-zero value for left to indicate we want the file)
    let peers = get_peers_from_tracker(&parsed_magnet.trackers, &info_hash_array, 999).await?;
    if peers.is_empty() {
        return Err("No peers available from tracker".into());
    }

    // Perform handshake with first peer
    let (mut stream, response) = handshake(&peers[0], &info_hash_array)
        .await
        .map_err(|e| -> Box<dyn Error> { e })?;

    // Check if peer supports extensions (reserved byte 5 has bit 0x10 set)
    let reserved_bytes = &response[20..28];
    let supports_extensions = (reserved_bytes[5] & 0x10) != 0;

    if supports_extensions {
        // Build extension handshake payload: {"m": {"ut_metadata": 1}}
        let mut m_dict = BTreeMap::new();
        m_dict.insert(b"ut_metadata".to_vec(), BencodeValue::Integer(1));

        let mut ext_handshake = BTreeMap::new();
        ext_handshake.insert(b"m".to_vec(), BencodeValue::Dictionary(m_dict));

        let payload = encode_bencode(&BencodeValue::Dictionary(ext_handshake));

        // Extension message: length (4 bytes) + msg_id (20) + ext_msg_id (0 for handshake) + payload
        let msg_len = (2 + payload.len()) as u32;
        let mut ext_msg = msg_len.to_be_bytes().to_vec();
        ext_msg.push(20); // Extension message ID
        ext_msg.push(0);  // Extension handshake ID
        ext_msg.extend(&payload);

        stream.write_all(&ext_msg).await?;

        // Read extension handshake response
        let mut len_buf = [0u8; 4];
        stream.read_exact(&mut len_buf).await?;
        let msg_len = u32::from_be_bytes(len_buf) as usize;

        let mut msg_buf = vec![0u8; msg_len];
        stream.read_exact(&mut msg_buf).await?;

        // Verify it's an extension message (ID 20) with handshake (ext ID 0)
        if msg_buf.len() >= 2 && msg_buf[0] == 20 && msg_buf[1] == 0 {
            // Parse the bencoded dictionary
            let mut payload_slice: &[u8] = &msg_buf[2..];
            let _ext_dict = decode_bencode(&mut payload_slice)?;
        }
    }

    let peer_id = &response[48..68];
    println!("Peer ID: {}", hex::encode(peer_id));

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
        Command::MagnetParse { uri } => handle_magnet_parse(uri)?,
        Command::MagnetHandshake { uri } => handle_magnet_handshake(uri).await?,
    }
    Ok(())
}
