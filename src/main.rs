mod bencode;
mod torrent;

use bencode::{BencodeValue, decode_bencode};
use torrent::{ParsedTorrent, PeerMessage, parse_torrent_file};

use clap::{Parser, Subcommand};
use rand::Rng;
use reqwest::Client;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    error::Error,
    path::PathBuf,
};
use thiserror::Error;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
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
) -> Result<(TcpStream, [u8; 68]), Box<dyn Error>> {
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
    let (_stream, response) = handshake(&peer, &info_hash_array).await?;

    let peer_id = &response[48..68];
    println!("Peer ID: {}", hex::encode(peer_id));

    Ok(())
}

async fn download_piece(
    stream: &mut TcpStream,
    piece_index: u32,
    piece_length: u32,
) -> Result<Vec<u8>, Box<dyn Error>> {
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

        let received = PeerMessage::from_bytes(&buf)?;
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
    let (mut stream, _response) = handshake(&peers[0], &info_hash_array).await?;

    // Read the Bitfield message
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).await?;
    let msg_len = u32::from_be_bytes(len_buf) as usize;
    let mut buf = vec![0u8; msg_len];
    stream.read_exact(&mut buf).await?;

    let received = PeerMessage::from_bytes(&buf)?;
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

    let received = PeerMessage::from_bytes(&buf)?;
    if !matches!(received, PeerMessage::Unchoke) {
        return Err("Expected Unchoke message after Interested".into());
    }

    // Calculate actual piece length (last piece may be smaller)
    let total_length = parsed.info.length as u32;
    let nominal_piece_length = parsed.info.piece_length as u32;
    let piece_length = if piece_index == num_pieces as u32 - 1 {
        // Last piece: may be smaller
        let remaining = total_length % nominal_piece_length;
        if remaining == 0 {
            nominal_piece_length
        } else {
            remaining
        }
    } else {
        nominal_piece_length
    };

    let piece_data = download_piece(&mut stream, piece_index, piece_length).await?;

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
    }
    Ok(())
}
