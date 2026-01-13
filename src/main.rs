mod bencode;
mod torrent;

use bencode::decode_bencode;
use torrent::{
    ParsedMagnet, ParsedTorrent, PeerMessage, PeerSession, PeerWorkerContext,
    SharedDownloadContext, TorrentInfo, get_peers_from_tracker, peer_worker,
};

use clap::{Parser, Subcommand};
use sha1::{Digest, Sha1};
use std::{collections::HashMap, error::Error, path::PathBuf, sync::Arc};
use thiserror::Error;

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
    /// Fetch torrent metadata from a magnet URI
    #[command(name = "magnet_info")]
    MagnetInfo {
        /// Magnet URI string
        uri: String,
    },
    /// Download a piece using a magnet link
    #[command(name = "magnet_download_piece")]
    MagnetDownloadPiece {
        /// Output file path
        #[arg(long = "output", short = 'o')]
        output: Option<PathBuf>,
        /// Magnet URI string
        uri: String,
        /// Piece index to be downloaded
        piece_index: u32,
    },
    /// Download a file using a magnet link
    #[command(name = "magnet_download")]
    MagnetDownload {
        /// Output file path
        #[arg(long = "output", short = 'o')]
        output: Option<PathBuf>,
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
    match ParsedTorrent::from_file(path) {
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
    let parsed = ParsedTorrent::from_file(path)?;
    let peers = parsed.get_peers().await?;
    for peer in peers {
        println!("{}", peer);
    }
    Ok(())
}

async fn handle_handshake(path: PathBuf, peer: String) -> Result<(), Box<dyn Error>> {
    let parsed = ParsedTorrent::from_file(path)?;
    let info_hash_array: [u8; 20] = parsed
        .info_hash()
        .try_into()
        .expect("Hash must be 20 bytes");

    let (session, _response) = PeerSession::connect(&peer, &info_hash_array)
        .await
        .map_err(|e| -> Box<dyn Error> { e })?;

    println!("Peer ID: {}", hex::encode(session.peer_id()));

    Ok(())
}

async fn handle_download_piece(
    output: Option<PathBuf>,
    path: PathBuf,
    piece_index: u32,
) -> Result<(), Box<dyn Error>> {
    let parsed = ParsedTorrent::from_file(path)?;
    let info_hash_array: [u8; 20] = parsed
        .info_hash()
        .try_into()
        .expect("Hash must be 20 bytes");
    let num_pieces = parsed.info.num_pieces();
    if piece_index as usize >= num_pieces {
        return Err("Piece index out of bounds".into());
    }

    let peers = parsed.get_peers().await?;
    if peers.is_empty() {
        return Err("No peers available from tracker".into());
    }
    let mut session = PeerSession::new(&peers[0], &info_hash_array)
        .await
        .map_err(|e| -> Box<dyn Error> { e })?;

    // Calculate actual piece length (last piece may be smaller)
    let piece_length = parsed.info.piece_length(piece_index);
    // Piece lengths are always within u32 range (typically 256KB-4MB)
    let piece_length_u32: u32 = piece_length
        .try_into()
        .expect("piece_length exceeds u32::MAX");

    let piece_data = session
        .download_piece(piece_index, piece_length_u32)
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

/// Try to assign a piece to any available worker in round-robin fashion.
/// Returns the next worker index to try and whether assignment succeeded.
async fn try_assign_piece(
    piece_index: u32,
    worker_txs: &[tokio::sync::mpsc::Sender<u32>],
    start_idx: usize,
) -> (usize, bool) {
    let num_workers = worker_txs.len();
    let mut idx = start_idx;
    for _ in 0..num_workers {
        if worker_txs[idx].send(piece_index).await.is_ok() {
            return ((idx + 1) % num_workers, true);
        }
        idx = (idx + 1) % num_workers;
    }
    (idx, false)
}

/// Spawns peer workers and returns their channel senders and join handles.
fn spawn_peer_workers(
    peers: Vec<String>,
    shared: Arc<SharedDownloadContext>,
    retry_tx: tokio::sync::mpsc::Sender<u32>,
    done_tx: tokio::sync::mpsc::Sender<()>,
) -> (
    Vec<tokio::sync::mpsc::Sender<u32>>,
    Vec<tokio::task::JoinHandle<()>>,
) {
    let mut worker_txs = Vec::new();
    let mut handles = Vec::new();

    for peer_addr in peers {
        let (work_tx, work_rx) = tokio::sync::mpsc::channel::<u32>(32);
        worker_txs.push(work_tx);

        let shared = Arc::clone(&shared);
        let retry_tx = retry_tx.clone();
        let done_tx = done_tx.clone();

        handles.push(tokio::spawn(async move {
            peer_worker(PeerWorkerContext {
                peer_addr,
                shared,
                work_rx,
                retry_tx,
                done_tx,
            })
            .await
        }));
    }

    (worker_txs, handles)
}

/// Assemble completed pieces into full file data.
fn assemble_pieces(
    completed: &HashMap<u32, Vec<u8>>,
    num_pieces: usize,
    total_length: u64,
) -> Result<Vec<u8>, Box<dyn Error>> {
    if completed.len() != num_pieces {
        return Err(format!(
            "Failed to download all pieces: got {}/{}",
            completed.len(),
            num_pieces
        )
        .into());
    }

    let mut full_data = Vec::with_capacity(total_length as usize);
    for piece_index in 0..num_pieces as u32 {
        let piece_data = completed
            .get(&piece_index)
            .ok_or_else(|| format!("Missing piece {}", piece_index))?;
        full_data.extend_from_slice(piece_data);
    }
    Ok(full_data)
}

/// Downloads all pieces using the provided shared context and peers.
/// Returns the assembled file data.
async fn download_all_pieces(
    shared: Arc<SharedDownloadContext>,
    peers: Vec<String>,
) -> Result<Vec<u8>, Box<dyn Error>> {
    let num_pieces = shared.num_pieces;

    let (retry_tx, mut retry_rx) = tokio::sync::mpsc::channel::<u32>(num_pieces);
    let (done_tx, mut done_rx) = tokio::sync::mpsc::channel::<()>(num_pieces);

    let (worker_txs, handles) = spawn_peer_workers(
        peers,
        Arc::clone(&shared),
        retry_tx.clone(),
        done_tx.clone(),
    );

    // Drop the original senders so channels close when all workers are done
    drop(retry_tx);
    drop(done_tx);

    // Distribute work to peers in round-robin fashion
    let distributor_handle = tokio::spawn(async move {
        let num_workers = worker_txs.len();
        if num_workers == 0 {
            return Err("No workers available to distribute pieces".to_string());
        }

        let mut worker_idx = 0;
        let mut failed_pieces = Vec::new();

        // Send initial pieces
        for piece_index in 0..num_pieces as u32 {
            let (next_idx, success) = try_assign_piece(piece_index, &worker_txs, worker_idx).await;
            worker_idx = next_idx;
            if !success {
                eprintln!(
                    "Warning: Piece {} could not be assigned - all workers unavailable",
                    piece_index
                );
                failed_pieces.push(piece_index);
            }
        }

        // Track completion and handle retries
        let mut completed_count = 0;
        while completed_count < num_pieces {
            tokio::select! {
                Some(()) = done_rx.recv() => completed_count += 1,
                Some(piece_index) = retry_rx.recv() => {
                    let (next_idx, success) =
                        try_assign_piece(piece_index, &worker_txs, worker_idx).await;
                    worker_idx = next_idx;
                    if !success {
                        eprintln!(
                            "Warning: Retry for piece {} failed - all workers unavailable",
                            piece_index
                        );
                        failed_pieces.push(piece_index);
                    }
                }
                else => break,
            }
        }

        drop(worker_txs);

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
    if let Err(e) = distributor_handle
        .await
        .unwrap_or_else(|e| Err(e.to_string()))
    {
        eprintln!("Distributor error: {}", e);
    }
    for handle in handles {
        if let Err(e) = handle.await {
            eprintln!("Worker error: {}", e);
        }
    }

    let completed = shared.completed_pieces.lock().await;
    assemble_pieces(&completed, num_pieces, shared.total_length)
}

async fn handle_download(output: Option<PathBuf>, path: PathBuf) -> Result<(), Box<dyn Error>> {
    let path_display = path.display().to_string();
    let parsed = ParsedTorrent::from_file(path)?;
    let shared = Arc::new(SharedDownloadContext::from_torrent(&parsed));

    let peers = parsed.get_peers().await?;

    let full_data = download_all_pieces(shared, peers).await?;

    let output_path = output.unwrap_or_else(|| PathBuf::from(&parsed.info.name));
    tokio::fs::write(&output_path, &full_data).await?;
    println!("Downloaded {} to {}.", path_display, output_path.display());

    Ok(())
}

fn handle_magnet_parse(uri: String) -> Result<(), Box<dyn Error>> {
    match ParsedMagnet::parse(&uri) {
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

/// Helper to establish a peer session from a magnet URI with extension support check.
/// Returns the session, handshake response, and whether the peer supports extensions.
async fn connect_magnet_peer(uri: &str) -> Result<(PeerSession, [u8; 68], bool), Box<dyn Error>> {
    let parsed_magnet = ParsedMagnet::parse(uri)?;

    // Convert hex info_hash to bytes
    let info_hash_bytes = hex::decode(&parsed_magnet.info_hash)?;
    let info_hash_array: [u8; 20] = info_hash_bytes
        .try_into()
        .map_err(|_| "Info hash must be 20 bytes")?;

    // Get peers from tracker
    let peers = get_peers_from_tracker(&parsed_magnet.trackers, &info_hash_array, 999).await?;
    if peers.is_empty() {
        return Err("No peers available from tracker".into());
    }

    // Perform handshake with first peer
    let (session, response) = PeerSession::connect(&peers[0], &info_hash_array)
        .await
        .map_err(|e| -> Box<dyn Error> { e })?;

    // Check if peer supports extensions (reserved byte 5 has bit 0x10 set)
    let reserved_bytes = &response[20..28];
    let supports_extensions = (reserved_bytes[5] & 0x10) != 0;

    Ok((session, response, supports_extensions))
}

/// Result of fetching metadata via the extension protocol
struct MagnetMetadataResult {
    session: PeerSession,
    info: TorrentInfo,
    parsed_magnet: ParsedMagnet,
}

/// Fetches torrent metadata from a magnet URI using the extension protocol.
/// Returns the session (ready for further use), parsed TorrentInfo, and the parsed magnet link.
async fn fetch_magnet_metadata(uri: &str) -> Result<MagnetMetadataResult, Box<dyn Error>> {
    let parsed_magnet = ParsedMagnet::parse(uri)?;
    let (mut session, _response, supports_extensions) = connect_magnet_peer(uri).await?;

    if !supports_extensions {
        return Err("Peer does not support extensions".into());
    }

    // Perform extension handshake
    let ext_result = session
        .extension_handshake()
        .await
        .map_err(|e| -> Box<dyn Error> { e })?;

    let ut_metadata_id = ext_result
        .ut_metadata_id
        .ok_or("Peer does not support ut_metadata extension")?;

    let metadata_size = ext_result
        .metadata_size
        .ok_or("Peer did not provide metadata_size")?;

    // Fetch all metadata pieces
    let metadata = session
        .fetch_metadata(ut_metadata_id, metadata_size)
        .await
        .map_err(|e| -> Box<dyn Error> { e })?;

    // Validate hash matches the info hash from the magnet link
    let computed_hash = Sha1::digest(&metadata);
    let expected_hash = hex::decode(&parsed_magnet.info_hash)?;
    if computed_hash.as_slice() != expected_hash.as_slice() {
        return Err(format!(
            "Metadata hash mismatch: expected {}, got {}",
            parsed_magnet.info_hash,
            hex::encode(computed_hash)
        )
        .into());
    }

    // Parse the metadata using TorrentInfo
    let info_dict = decode_bencode(&mut metadata.as_slice())?;
    let info = TorrentInfo::try_from(&info_dict)?;

    Ok(MagnetMetadataResult {
        session,
        info,
        parsed_magnet,
    })
}

async fn handle_magnet_handshake(uri: String) -> Result<(), Box<dyn Error>> {
    let (mut session, _response, supports_extensions) = connect_magnet_peer(&uri).await?;

    if supports_extensions {
        let ext_result = session
            .extension_handshake()
            .await
            .map_err(|e| -> Box<dyn Error> { e })?;

        println!("Peer ID: {}", hex::encode(session.peer_id()));
        if let Some(ut_metadata_id) = ext_result.ut_metadata_id {
            println!("Peer Metadata Extension ID: {}", ut_metadata_id);
        }
        return Ok(());
    }

    println!("Peer ID: {}", hex::encode(session.peer_id()));

    Ok(())
}

async fn handle_magnet_info(uri: String) -> Result<(), Box<dyn Error>> {
    let result = fetch_magnet_metadata(&uri).await?;

    // Print output
    if !result.parsed_magnet.trackers.is_empty() {
        println!("Tracker URL: {}", result.parsed_magnet.trackers[0]);
    }
    println!("Length: {}", result.info.length);
    println!("Info Hash: {}", result.parsed_magnet.info_hash);
    println!("Piece Length: {}", result.info.piece_length);
    println!("Piece Hashes:");
    for piece_hash in &result.info.pieces {
        println!("{}", hex::encode(piece_hash));
    }

    Ok(())
}

async fn handle_magnet_download_piece(
    output: Option<PathBuf>,
    uri: String,
    piece_index: u32,
) -> Result<(), Box<dyn Error>> {
    let MagnetMetadataResult {
        mut session,
        info,
        parsed_magnet: _,
    } = fetch_magnet_metadata(&uri).await?;

    // Validate piece index
    let num_pieces = info.num_pieces();
    if piece_index as usize >= num_pieces {
        return Err(format!(
            "Piece index {} out of bounds (total pieces: {})",
            piece_index, num_pieces
        )
        .into());
    }

    // Calculate piece length for this specific piece
    let piece_length = info.piece_length(piece_index);
    let piece_length_u32: u32 = piece_length
        .try_into()
        .expect("piece_length exceeds u32::MAX");

    // Now we need to set up the session for downloading pieces
    // Note: Bitfield was already received and discarded during extension/metadata exchange
    // Just send Interested and wait for Unchoke
    session
        .send_message(&PeerMessage::Interested)
        .await
        .map_err(|e| -> Box<dyn Error> { e })?;

    // Wait for Unchoke message
    loop {
        let received = session
            .read_message()
            .await
            .map_err(|e| -> Box<dyn Error> { e })?;
        match received {
            PeerMessage::Unchoke => break,
            PeerMessage::Choke => continue,
            PeerMessage::Have { .. } => continue,
            PeerMessage::Bitfield { .. } => continue,
            _ => continue,
        }
    }

    // Download the piece
    let piece_data = session
        .download_piece(piece_index, piece_length_u32)
        .await
        .map_err(|e| -> Box<dyn Error> { e })?;

    // Verify piece hash
    let computed_hash = Sha1::digest(&piece_data);
    let expected_hash = &info.pieces[piece_index as usize];
    if computed_hash.as_slice() != expected_hash {
        return Err(format!(
            "Piece {} hash mismatch: expected {}, got {}",
            piece_index,
            hex::encode(expected_hash),
            hex::encode(computed_hash)
        )
        .into());
    }

    // Write to file or print result
    if let Some(output_path) = output {
        tokio::fs::write(&output_path, &piece_data).await?;
        println!(
            "Piece {} downloaded to {}.",
            piece_index,
            output_path.display()
        );
    } else {
        println!(
            "Downloaded piece {} ({} bytes)",
            piece_index,
            piece_data.len()
        );
    }

    Ok(())
}

async fn handle_magnet_download(
    output: Option<PathBuf>,
    uri: String,
) -> Result<(), Box<dyn Error>> {
    let MagnetMetadataResult {
        session: _,
        info,
        parsed_magnet,
    } = fetch_magnet_metadata(&uri).await?;

    // Convert hex info_hash to bytes
    let info_hash_bytes = hex::decode(&parsed_magnet.info_hash)?;
    let info_hash_array: [u8; 20] = info_hash_bytes
        .try_into()
        .map_err(|_| "Info hash must be 20 bytes")?;

    // Create shared context from info
    let shared = Arc::new(SharedDownloadContext::from_info(&info, info_hash_array));

    // Get peers from tracker
    let peers = get_peers_from_tracker(
        &parsed_magnet.trackers,
        &info_hash_array,
        info.length as u64,
    )
    .await?;
    if peers.is_empty() {
        return Err("No peers available from tracker".into());
    }

    let full_data = download_all_pieces(shared, peers).await?;

    let output_path = output.unwrap_or_else(|| PathBuf::from(&info.name));
    tokio::fs::write(&output_path, &full_data).await?;
    println!("Downloaded {} to {}.", info.name, output_path.display());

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
        Command::MagnetInfo { uri } => handle_magnet_info(uri).await?,
        Command::MagnetDownloadPiece {
            output,
            uri,
            piece_index,
        } => handle_magnet_download_piece(output, uri, piece_index).await?,
        Command::MagnetDownload { output, uri } => handle_magnet_download(output, uri).await?,
    }
    Ok(())
}
