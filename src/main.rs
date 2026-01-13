mod bencode;
mod torrent;

use bencode::{BencodeValue, decode_bencode};
use torrent::{ParsedTorrent, PeerMessage, parse_torrent_file};

use clap::{Parser, Subcommand};
use rand::Rng;
use reqwest::Client;
use sha1::{Digest, Sha1};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    error::Error,
    path::PathBuf,
    sync::Arc,
};
use thiserror::Error;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::Mutex,
};

fn urlencode_bytes(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("%{:02x}", b)).collect()
}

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
    }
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

pub async fn get_peers(parsed: &ParsedTorrent) -> Result<Vec<String>, Box<dyn Error>> {
    let client = Client::new();

    // TODO: Generate a peer_id at startup for download commands.
    let url_params = format!(
        "?info_hash={}&peer_id={}&port=6881&uploaded=0&downloaded=0&left={}&compact=1",
        urlencode_bytes(&parsed.info_hash()),
        "00112233445566778899", // Fixed 20-byte Peer ID for now
        parsed.info.length
    );

    let url = format!("{}{}", parsed.tracker_url, url_params);

    let response = client.get(url).send().await?;
    let response_bytes = response.bytes().await?;

    let mut slice: &[u8] = &response_bytes;
    let decoded = decode_bencode(&mut slice)
        .map_err(|e| format!("Failed to decode tracker response: {}", e))?;

    // Extract the peers
    if let BencodeValue::Dictionary(dict) = decoded
        && let Some(BencodeValue::ByteString(peers)) = dict.get(b"peers".as_slice())
    {
        let mut peer_list = Vec::new();

        for chunk in peers.chunks(6) {
            if chunk.len() < 6 {
                continue;
            }

            let ip = format!("{}.{}.{}.{}", chunk[0], chunk[1], chunk[2], chunk[3]);
            let port = u16::from_be_bytes([chunk[4], chunk[5]]);
            peer_list.push(format!("{}:{}", ip, port));
        }
        return Ok(peer_list);
    }
    Err("Tracker response did not contain valid peers".into())
}

async fn handle_peers(path: PathBuf) -> Result<(), Box<dyn Error>> {
    let parsed = parse_torrent_file(path)?;
    let peers = get_peers(&parsed).await?;
    for peer in peers {
        println!("{}", peer);
    }
    Ok(())
}

async fn handshake(
    peer_addr: &str,
    info_hash: &[u8; 20],
) -> Result<(TcpStream, [u8; 68]), Box<dyn Error + Send + Sync>> {
    let mut stream = TcpStream::connect(peer_addr).await?;

    let mut message = Vec::with_capacity(68);
    message.push(19);
    message.extend_from_slice(b"BitTorrent protocol");
    message.extend_from_slice(&[0u8; 8]); // reserved
    message.extend_from_slice(info_hash);
    message.extend_from_slice(&rand::rng().random::<[u8; 20]>()); // Peer ID

    stream.write_all(&message).await?;

    let mut response = [0u8; 68];
    stream.read_exact(&mut response).await?;

    if &response[28..48] != info_hash {
        return Err("Handshake info_hash mismatch".into());
    }

    Ok((stream, response))
}

async fn handle_handshake(path: PathBuf, peer: String) -> Result<(), Box<dyn Error>> {
    let parsed = parse_torrent_file(path)?;
    let info_hash_array: [u8; 20] = parsed
        .info_hash()
        .try_into()
        .expect("Hash must be 20 bytes");

    // We ignore the stream here because this specific command only cares about the Peer ID
    let (_stream, response) = handshake(&peer, &info_hash_array).await
        .map_err(|e| -> Box<dyn Error> { e })?;

    let peer_id = &response[48..68];
    println!("Peer ID: {}", hex::encode(peer_id));

    Ok(())
}

async fn download_piece(
    stream: &mut TcpStream,
    piece_index: u32,
    piece_length: u32,
) -> Result<Vec<u8>, Box<dyn Error + Send + Sync>> {
    const BLOCK_SIZE: u32 = 16384; // 16 KiB
    const PIPELINE_SIZE: usize = 5;

    // Pre-calculate all blocks needed for this piece
    let mut pending_requests: VecDeque<(u32, u32)> = VecDeque::new(); // (offset, length)
    let mut offset: u32 = 0;
    while offset < piece_length {
        let req_length = std::cmp::min(BLOCK_SIZE, piece_length - offset);
        pending_requests.push_back((offset, req_length));
        offset += req_length;
    }

    let mut outstanding: HashSet<u32> = HashSet::new(); // tracks begin offsets in flight
    let mut received_blocks: HashMap<u32, Vec<u8>> = HashMap::new();
    let mut len_buf = [0u8; 4];

    // Send initial burst of requests (up to PIPELINE_SIZE)
    while outstanding.len() < PIPELINE_SIZE && !pending_requests.is_empty() {
        let (begin, length) = pending_requests.pop_front().unwrap();
        let request_message = PeerMessage::Request {
            index: piece_index,
            begin,
            length,
        }
        .to_bytes();
        stream.write_all(&request_message).await?;
        outstanding.insert(begin);
    }

    // Receive responses and keep pipeline full
    while !outstanding.is_empty() {
        stream.read_exact(&mut len_buf).await?;
        let msg_len = u32::from_be_bytes(len_buf) as usize;

        // Handle keep-alive messages (length 0)
        if msg_len == 0 {
            continue;
        }

        let mut buf = vec![0u8; msg_len];
        stream.read_exact(&mut buf).await?;

        let received = PeerMessage::from_bytes(&buf)
            .map_err(|e| -> Box<dyn Error + Send + Sync> { e.to_string().into() })?;
        match received {
            PeerMessage::Piece {
                index,
                begin,
                block,
            } => {
                if index != piece_index {
                    return Err("Received piece for wrong index".into());
                }
                if !outstanding.remove(&begin) {
                    return Err("Received unexpected block".into());
                }
                received_blocks.insert(begin, block);

                // Immediately send next request to keep pipeline full
                if let Some((next_begin, next_length)) = pending_requests.pop_front() {
                    let request_message = PeerMessage::Request {
                        index: piece_index,
                        begin: next_begin,
                        length: next_length,
                    }
                    .to_bytes();
                    stream.write_all(&request_message).await?;
                    outstanding.insert(next_begin);
                }
            }
            PeerMessage::Choke => {
                return Err("Peer choked us during download".into());
            }
            _ => {
                // Ignore other messages (e.g., Have, Bitfield updates) and continue
                continue;
            }
        }
    }

    // Reassemble piece data in correct order
    let mut piece_data = Vec::with_capacity(piece_length as usize);
    offset = 0;
    while offset < piece_length {
        let block = received_blocks
            .remove(&offset)
            .ok_or("Missing block during reassembly")?;
        offset += block.len() as u32;
        piece_data.extend(block);
    }

    Ok(piece_data)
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
    let mut stream = setup_peer_session(&peers[0], &info_hash_array).await
        .map_err(|e| -> Box<dyn Error> { e })?;

    // Calculate actual piece length (last piece may be smaller)
    let total_length = parsed.info.length as u64;
    let nominal_piece_length = parsed.info.piece_length as u64;
    let piece_length = calculate_piece_length(piece_index, num_pieces, total_length, nominal_piece_length);
    // Piece lengths are always within u32 range (typically 256KB-4MB)
    let piece_length_u32: u32 = piece_length.try_into().expect("piece_length exceeds u32::MAX");

    let piece_data = download_piece(&mut stream, piece_index, piece_length_u32).await
        .map_err(|e| -> Box<dyn Error> { e })?;

    // Verify piece hash
    let computed_hash = Sha1::digest(&piece_data);
    let expected_hash = &parsed.info.pieces[piece_index as usize * 20..(piece_index as usize + 1) * 20];
    if computed_hash.as_slice() != expected_hash {
        return Err(format!(
            "Piece {} hash mismatch: expected {}, got {}",
            piece_index,
            hex::encode(expected_hash),
            hex::encode(computed_hash)
        ).into());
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

/// Sets up a peer connection: handshake, bitfield, interested, and unchoke.
/// Returns the ready-to-use stream on success.
async fn setup_peer_session(
    peer_addr: &str,
    info_hash: &[u8; 20],
) -> Result<TcpStream, Box<dyn Error + Send + Sync>> {
    let (mut stream, _response) = handshake(peer_addr, info_hash).await?;

    // Read the Bitfield message
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).await?;
    let msg_len = u32::from_be_bytes(len_buf) as usize;
    let mut buf = vec![0u8; msg_len];
    stream.read_exact(&mut buf).await?;
    let received = PeerMessage::from_bytes(&buf)
        .map_err(|e| -> Box<dyn Error + Send + Sync> { e.to_string().into() })?;
    if !matches!(received, PeerMessage::Bitfield { .. }) {
        return Err("Expected Bitfield message after handshake".into());
    }

    let message = PeerMessage::Interested.to_bytes();
    stream.write_all(&message).await?;

    // Read the Unchoke message
    stream.read_exact(&mut len_buf).await?;
    let msg_len = u32::from_be_bytes(len_buf) as usize;
    let mut buf = vec![0u8; msg_len];
    stream.read_exact(&mut buf).await?;
    let received = PeerMessage::from_bytes(&buf)
        .map_err(|e| -> Box<dyn Error + Send + Sync> { e.to_string().into() })?;
    if !matches!(received, PeerMessage::Unchoke) {
        return Err("Expected Unchoke message after Interested".into());
    }

    Ok(stream)
}

/// Calculates the piece length for a given piece index
fn calculate_piece_length(piece_index: u32, num_pieces: usize, total_length: u64, nominal_piece_length: u64) -> u64 {
    if piece_index == num_pieces as u32 - 1 {
        let remaining = total_length % nominal_piece_length;
        if remaining == 0 {
            nominal_piece_length
        } else {
            remaining
        }
    } else {
        nominal_piece_length
    }
}

/// Worker that downloads pieces from a single peer
async fn peer_worker(
    peer_addr: String,
    info_hash: [u8; 20],
    pieces_hashes: Arc<Vec<[u8; 20]>>,
    num_pieces: usize,
    total_length: u64,
    nominal_piece_length: u64,
    work_queue: Arc<Mutex<VecDeque<u32>>>,
    completed_pieces: Arc<Mutex<HashMap<u32, Vec<u8>>>>,
    completed_count: Arc<Mutex<usize>>,
) {
    // Try to set up the peer session
    let mut stream = match setup_peer_session(&peer_addr, &info_hash).await {
        Ok(s) => s,
        Err(e) => {
            eprintln!("Failed to connect to peer {}: {}", peer_addr, e);
            return;
        }
    };

    loop {
        // Check if all pieces are done
        {
            let count = completed_count.lock().await;
            if *count >= num_pieces {
                break;
            }
        }

        // Get a piece from the work queue
        let piece_index = {
            let mut queue = work_queue.lock().await;
            queue.pop_front()
        };

        let piece_index = match piece_index {
            Some(idx) => idx,
            None => {
                // No work available, check if we're done
                let count = completed_count.lock().await;
                if *count >= num_pieces {
                    break;
                }
                // Yield and try again
                tokio::task::yield_now().await;
                continue;
            }
        };

        // Check if this piece was already completed by another worker
        {
            let completed = completed_pieces.lock().await;
            if completed.contains_key(&piece_index) {
                continue;
            }
        }

        let piece_length = calculate_piece_length(piece_index, num_pieces, total_length, nominal_piece_length);
        // Piece lengths are always within u32 range (typically 256KB-4MB)
        let piece_length_u32: u32 = piece_length.try_into().expect("piece_length exceeds u32::MAX");

        // Attempt to download the piece
        match download_piece(&mut stream, piece_index, piece_length_u32).await {
            Ok(piece_data) => {
                // Verify piece hash
                let computed_hash = Sha1::digest(&piece_data);
                let expected_hash = &pieces_hashes[piece_index as usize];

                if computed_hash.as_slice() == expected_hash {
                    // Success! Store the piece
                    let mut completed = completed_pieces.lock().await;
                    if !completed.contains_key(&piece_index) {
                        completed.insert(piece_index, piece_data);
                        let mut count = completed_count.lock().await;
                        *count += 1;
                    }
                } else {
                    // Hash mismatch, put piece back in queue
                    eprintln!(
                        "Piece {} hash mismatch from peer {}, re-queuing",
                        piece_index, peer_addr
                    );
                    let mut queue = work_queue.lock().await;
                    queue.push_back(piece_index);
                }
            }
            Err(e) => {
                // Download failed, put piece back in queue
                eprintln!(
                    "Failed to download piece {} from peer {}: {}, re-queuing",
                    piece_index, peer_addr, e
                );
                let mut queue = work_queue.lock().await;
                queue.push_back(piece_index);

                // Try to reconnect
                match setup_peer_session(&peer_addr, &info_hash).await {
                    Ok(s) => stream = s,
                    Err(_) => {
                        // Can't reconnect, worker exits
                        return;
                    }
                }
            }
        }
    }
}

async fn handle_download(
    output: Option<PathBuf>,
    path: PathBuf,
) -> Result<(), Box<dyn Error>> {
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
    let work_queue: Arc<Mutex<VecDeque<u32>>> = Arc::new(Mutex::new(
        (0..num_pieces as u32).collect()
    ));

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
        ).into());
    }

    // Assemble the full file in order
    let mut full_data: Vec<u8> = Vec::with_capacity(total_length as usize);
    for piece_index in 0..num_pieces as u32 {
        let piece_data = completed.get(&piece_index)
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
