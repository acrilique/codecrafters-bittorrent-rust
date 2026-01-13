use crate::BitTorrentError;
use crate::bencode::{BencodeValue, decode_bencode, encode_bencode};

use rand::Rng;
use reqwest::Client;
use sha1::{Digest, Sha1};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    error::Error,
    fs,
    path::PathBuf,
    sync::Arc,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::Mutex,
};

pub struct ParsedTorrent {
    pub tracker_url: String,
    pub info: TorrentInfo,
    pub info_dict: BencodeValue,
}

impl ParsedTorrent {
    pub fn info_hash(&self) -> Vec<u8> {
        Sha1::digest(encode_bencode(&self.info_dict)).to_vec()
    }
}

pub struct TorrentInfo {
    pub length: i64,
    pub name: String,
    pub piece_length: i64,
    pub pieces: Vec<u8>,
}

impl TryFrom<&BencodeValue> for TorrentInfo {
    type Error = BitTorrentError;

    fn try_from(value: &BencodeValue) -> Result<Self, Self::Error> {
        if let BencodeValue::Dictionary(dict) = value {
            let length = match dict.get(b"length".as_slice()) {
                Some(BencodeValue::Integer(i)) => *i,
                _ => return Err(BitTorrentError::MalformedTorrent),
            };
            let name = match dict.get(b"name".as_slice()) {
                Some(BencodeValue::ByteString(bytes)) => String::from_utf8_lossy(bytes).to_string(),
                _ => return Err(BitTorrentError::MalformedTorrent),
            };
            let piece_length = match dict.get(b"piece length".as_slice()) {
                Some(BencodeValue::Integer(i)) => *i,
                _ => return Err(BitTorrentError::MalformedTorrent),
            };
            let pieces = match dict.get(b"pieces".as_slice()) {
                Some(BencodeValue::ByteString(bytes)) => bytes.clone(),
                _ => return Err(BitTorrentError::MalformedTorrent),
            };
            Ok(TorrentInfo {
                length,
                name,
                piece_length,
                pieces,
            })
        } else {
            Err(BitTorrentError::MalformedTorrent)
        }
    }
}

#[repr(u8)]
pub enum PeerMessageId {
    Choke = 0,
    Unchoke = 1,
    Interested = 2,
    NotInterested = 3,
    Have = 4,
    Bitfield = 5,
    Request = 6,
    Piece = 7,
    Cancel = 8,
}

impl TryFrom<u8> for PeerMessageId {
    type Error = BitTorrentError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(Self::Choke),
            1 => Ok(Self::Unchoke),
            2 => Ok(Self::Interested),
            3 => Ok(Self::NotInterested),
            4 => Ok(Self::Have),
            5 => Ok(Self::Bitfield),
            6 => Ok(Self::Request),
            7 => Ok(Self::Piece),
            8 => Ok(Self::Cancel),
            _ => Err(BitTorrentError::ParseError),
        }
    }
}

#[derive(Debug)]
pub enum PeerMessage {
    Choke,
    Unchoke,
    Interested,
    NotInterested,
    Have {
        piece_index: u32,
    },
    Bitfield {
        bitfield: Vec<u8>,
    },
    Request {
        index: u32,
        begin: u32,
        length: u32,
    },
    Piece {
        index: u32,
        begin: u32,
        block: Vec<u8>,
    },
    Cancel {
        index: u32,
        begin: u32,
        length: u32,
    },
}

impl PeerMessage {
    /// Parse a peer message from bytes (without the 4-byte length prefix).
    /// The caller should read the length prefix separately and pass only the payload.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, BitTorrentError> {
        if bytes.is_empty() {
            return Err(BitTorrentError::ParseError);
        }

        let message_id = PeerMessageId::try_from(bytes[0])?;

        match message_id {
            PeerMessageId::Choke => Ok(PeerMessage::Choke),
            PeerMessageId::Unchoke => Ok(PeerMessage::Unchoke),
            PeerMessageId::Interested => Ok(PeerMessage::Interested),
            PeerMessageId::NotInterested => Ok(PeerMessage::NotInterested),
            PeerMessageId::Have => {
                if bytes.len() < 5 {
                    return Err(BitTorrentError::ParseError);
                }
                let piece_index = u32::from_be_bytes([bytes[1], bytes[2], bytes[3], bytes[4]]);
                Ok(PeerMessage::Have { piece_index })
            }
            PeerMessageId::Bitfield => {
                let bitfield = bytes[1..].to_vec();
                Ok(PeerMessage::Bitfield { bitfield })
            }
            PeerMessageId::Request => {
                if bytes.len() < 13 {
                    return Err(BitTorrentError::ParseError);
                }
                let index = u32::from_be_bytes([bytes[1], bytes[2], bytes[3], bytes[4]]);
                let begin = u32::from_be_bytes([bytes[5], bytes[6], bytes[7], bytes[8]]);
                let req_length = u32::from_be_bytes([bytes[9], bytes[10], bytes[11], bytes[12]]);
                Ok(PeerMessage::Request {
                    index,
                    begin,
                    length: req_length,
                })
            }
            PeerMessageId::Piece => {
                if bytes.len() < 9 {
                    return Err(BitTorrentError::ParseError);
                }
                let index = u32::from_be_bytes([bytes[1], bytes[2], bytes[3], bytes[4]]);
                let begin = u32::from_be_bytes([bytes[5], bytes[6], bytes[7], bytes[8]]);
                let block = bytes[9..].to_vec();
                Ok(PeerMessage::Piece {
                    index,
                    begin,
                    block,
                })
            }
            PeerMessageId::Cancel => {
                if bytes.len() < 13 {
                    return Err(BitTorrentError::ParseError);
                }
                let index = u32::from_be_bytes([bytes[1], bytes[2], bytes[3], bytes[4]]);
                let begin = u32::from_be_bytes([bytes[5], bytes[6], bytes[7], bytes[8]]);
                let req_length = u32::from_be_bytes([bytes[9], bytes[10], bytes[11], bytes[12]]);
                Ok(PeerMessage::Cancel {
                    index,
                    begin,
                    length: req_length,
                })
            }
        }
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        match self {
            PeerMessage::Choke => vec![0, 0, 0, 1, PeerMessageId::Choke as u8],
            PeerMessage::Unchoke => vec![0, 0, 0, 1, PeerMessageId::Unchoke as u8],
            PeerMessage::Interested => vec![0, 0, 0, 1, PeerMessageId::Interested as u8],
            PeerMessage::NotInterested => vec![0, 0, 0, 1, PeerMessageId::NotInterested as u8],
            PeerMessage::Have { piece_index } => {
                let mut bytes = vec![0, 0, 0, 5, PeerMessageId::Have as u8];
                bytes.extend(&piece_index.to_be_bytes());
                bytes
            }
            PeerMessage::Bitfield { bitfield } => {
                let length = (1 + bitfield.len()) as u32;
                let mut bytes = length.to_be_bytes().to_vec();
                bytes.push(PeerMessageId::Bitfield as u8);
                bytes.extend(bitfield);
                bytes
            }
            PeerMessage::Request {
                index,
                begin,
                length,
            } => {
                let mut bytes = vec![0, 0, 0, 13, PeerMessageId::Request as u8];
                bytes.extend(&index.to_be_bytes());
                bytes.extend(&begin.to_be_bytes());
                bytes.extend(&length.to_be_bytes());
                bytes
            }
            PeerMessage::Piece {
                index,
                begin,
                block,
            } => {
                let length = (9 + block.len()) as u32;
                let mut bytes = length.to_be_bytes().to_vec();
                bytes.push(PeerMessageId::Piece as u8);
                bytes.extend(&index.to_be_bytes());
                bytes.extend(&begin.to_be_bytes());
                bytes.extend(block);
                bytes
            }
            PeerMessage::Cancel {
                index,
                begin,
                length,
            } => {
                let mut bytes = vec![0, 0, 0, 13, PeerMessageId::Cancel as u8];
                bytes.extend(&index.to_be_bytes());
                bytes.extend(&begin.to_be_bytes());
                bytes.extend(&length.to_be_bytes());
                bytes
            }
        }
    }
}

pub fn parse_torrent_file(path: PathBuf) -> Result<ParsedTorrent, BitTorrentError> {
    let encoded = fs::read(path)?;
    let decoded = decode_bencode(&mut encoded.as_slice())?;

    if let BencodeValue::Dictionary(ref dict) = decoded {
        let tracker_url = match dict.get("announce".as_bytes()) {
            Some(BencodeValue::ByteString(bytes)) => String::from_utf8_lossy(bytes).to_string(),
            _ => return Err(BitTorrentError::MalformedTorrent),
        };

        let info_value = dict
            .get("info".as_bytes())
            .ok_or(BitTorrentError::MalformedTorrent)?;

        let info_struct = TorrentInfo::try_from(info_value)?;

        return Ok(ParsedTorrent {
            tracker_url,
            info: info_struct,
            info_dict: info_value.clone(),
        });
    }

    Err(BitTorrentError::MalformedTorrent)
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

pub async fn handshake(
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

pub async fn download_piece(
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

/// Sets up a peer connection: handshake, bitfield, interested, and unchoke.
/// Returns the ready-to-use stream on success.
pub async fn setup_peer_session(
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
pub fn calculate_piece_length(
    piece_index: u32,
    num_pieces: usize,
    total_length: u64,
    nominal_piece_length: u64,
) -> u64 {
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
pub async fn peer_worker(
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

        let piece_length =
            calculate_piece_length(piece_index, num_pieces, total_length, nominal_piece_length);
        // Piece lengths are always within u32 range (typically 256KB-4MB)
        let piece_length_u32: u32 = piece_length
            .try_into()
            .expect("piece_length exceeds u32::MAX");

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

fn urlencode_bytes(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("%{:02x}", b)).collect()
}
