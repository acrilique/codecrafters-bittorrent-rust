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
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpStream, UdpSocket},
    sync::{Mutex, mpsc},
    time::timeout,
};

/// Block size for piece downloads (16 KiB)
pub const BLOCK_SIZE: u32 = 16384;
/// Number of concurrent requests to pipeline
pub const PIPELINE_SIZE: usize = 5;
/// Maximum peer message length to prevent malicious allocations (1 MiB)
const MAX_MSG_LEN: usize = 1 << 20;

pub struct ParsedTorrent {
    pub tracker_url: String,
    pub tracker_urls: Vec<String>,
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
    pub pieces: Vec<[u8; 20]>,
}

impl TorrentInfo {
    /// Returns the number of pieces in the torrent
    pub fn num_pieces(&self) -> usize {
        self.pieces.len()
    }
}

impl TryFrom<&BencodeValue> for TorrentInfo {
    type Error = BitTorrentError;

    fn try_from(value: &BencodeValue) -> Result<Self, Self::Error> {
        if let BencodeValue::Dictionary(dict) = value {
            // Try single-file mode first (has "length" key)
            // If not present, try multi-file mode (has "files" key)
            let length = match dict.get(b"length".as_slice()) {
                Some(BencodeValue::Integer(i)) => *i,
                _ => {
                    // Multi-file mode: sum up all file lengths
                    match dict.get(b"files".as_slice()) {
                        Some(BencodeValue::List(files)) => {
                            let mut total_length: i64 = 0;
                            for file in files {
                                if let BencodeValue::Dictionary(file_dict) = file {
                                    if let Some(BencodeValue::Integer(file_len)) =
                                        file_dict.get(b"length".as_slice())
                                    {
                                        total_length += file_len;
                                    } else {
                                        return Err(BitTorrentError::MalformedTorrent);
                                    }
                                } else {
                                    return Err(BitTorrentError::MalformedTorrent);
                                }
                            }
                            total_length
                        }
                        _ => return Err(BitTorrentError::MalformedTorrent),
                    }
                }
            };
            let name = match dict.get(b"name".as_slice()) {
                Some(BencodeValue::ByteString(bytes)) => String::from_utf8_lossy(bytes).to_string(),
                _ => return Err(BitTorrentError::MalformedTorrent),
            };
            let piece_length = match dict.get(b"piece length".as_slice()) {
                Some(BencodeValue::Integer(i)) => *i,
                _ => return Err(BitTorrentError::MalformedTorrent),
            };
            let pieces_raw = match dict.get(b"pieces".as_slice()) {
                Some(BencodeValue::ByteString(bytes)) => bytes,
                _ => return Err(BitTorrentError::MalformedTorrent),
            };

            // Validate pieces length is a multiple of 20
            if pieces_raw.len() % 20 != 0 {
                return Err(BitTorrentError::MalformedTorrent);
            }

            // Convert to array of 20-byte hashes
            let pieces: Vec<[u8; 20]> = pieces_raw
                .chunks_exact(20)
                .map(|chunk| {
                    let mut arr = [0u8; 20];
                    arr.copy_from_slice(chunk);
                    arr
                })
                .collect();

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

async fn get_udp_peers(
    tracker_url: &str,
    info_hash: &[u8; 20],
    peer_id: &[u8; 20],
    left: u64,
) -> Result<Vec<String>, Box<dyn Error + Send + Sync>> {
    // 1. Parse UDP URL
    let url_part = tracker_url
        .strip_prefix("udp://")
        .ok_or("Invalid UDP URL")?;
    // Remove any path part (e.g. /announce)
    let host_port = url_part.split('/').next().unwrap_or(url_part);

    // 2. Bind UDP socket
    let socket = UdpSocket::bind("0.0.0.0:0")
        .await
        .map_err(|e| Box::new(e) as Box<dyn Error + Send + Sync>)?;
    socket
        .connect(host_port)
        .await
        .map_err(|e| Box::new(e) as Box<dyn Error + Send + Sync>)?;

    // 3. Connect Request
    let protocol_id: u64 = 0x41727101980;
    let action_connect: u32 = 0;
    let transaction_id: u32 = rand::rng().random();

    let mut connect_req = Vec::with_capacity(16);
    connect_req.extend_from_slice(&protocol_id.to_be_bytes());
    connect_req.extend_from_slice(&action_connect.to_be_bytes());
    connect_req.extend_from_slice(&transaction_id.to_be_bytes());

    socket
        .send(&connect_req)
        .await
        .map_err(|e| Box::new(e) as Box<dyn Error + Send + Sync>)?;

    // Wait for response with timeout
    let mut buf = vec![0u8; 1024];
    let (len, _) = timeout(Duration::from_secs(5), socket.recv_from(&mut buf))
        .await
        .map_err(|_| "UDP connect timeout")?
        .map_err(|e| Box::new(e) as Box<dyn Error + Send + Sync>)?;

    let resp = &buf[..len];
    if resp.len() < 16 {
        return Err("Invalid connect response length".into());
    }

    let action = u32::from_be_bytes(resp[0..4].try_into().unwrap());
    let res_transaction_id = u32::from_be_bytes(resp[4..8].try_into().unwrap());

    if res_transaction_id != transaction_id {
        return Err("Transaction ID mismatch".into());
    }
    if action != 0 {
        return Err(format!("Connect failed with action {}", action).into());
    }

    let connection_id = u64::from_be_bytes(resp[8..16].try_into().unwrap());

    // 4. Announce Request
    let action_announce: u32 = 1;
    let transaction_id_announce: u32 = rand::rng().random();
    // Default values
    let downloaded: u64 = 0;
    let uploaded: u64 = 0;
    let event: u32 = 0; // none
    let ip_address: u32 = 0;
    let key: u32 = rand::rng().random();
    let num_want: i32 = -1;
    let port: u16 = 6881;

    let mut announce_req = Vec::with_capacity(98);
    announce_req.extend_from_slice(&connection_id.to_be_bytes());
    announce_req.extend_from_slice(&action_announce.to_be_bytes());
    announce_req.extend_from_slice(&transaction_id_announce.to_be_bytes());
    announce_req.extend_from_slice(info_hash);
    announce_req.extend_from_slice(peer_id);
    announce_req.extend_from_slice(&downloaded.to_be_bytes());
    announce_req.extend_from_slice(&left.to_be_bytes());
    announce_req.extend_from_slice(&uploaded.to_be_bytes());
    announce_req.extend_from_slice(&event.to_be_bytes());
    announce_req.extend_from_slice(&ip_address.to_be_bytes());
    announce_req.extend_from_slice(&key.to_be_bytes());
    announce_req.extend_from_slice(&num_want.to_be_bytes());
    announce_req.extend_from_slice(&port.to_be_bytes());

    socket
        .send(&announce_req)
        .await
        .map_err(|e| Box::new(e) as Box<dyn Error + Send + Sync>)?;

    // Wait for response
    let (len, _) = timeout(Duration::from_secs(5), socket.recv_from(&mut buf))
        .await
        .map_err(|_| "UDP announce timeout")?
        .map_err(|e| Box::new(e) as Box<dyn Error + Send + Sync>)?;

    let resp = &buf[..len];
    if resp.len() < 20 {
        return Err("Invalid announce response length".into());
    }

    let action = u32::from_be_bytes(resp[0..4].try_into().unwrap());
    let res_transaction_id = u32::from_be_bytes(resp[4..8].try_into().unwrap());

    if res_transaction_id != transaction_id_announce {
        return Err("Transaction ID mismatch".into());
    }
    if action != 1 {
        return Err(format!("Announce failed with action {}", action).into());
    }

    // Parse peers
    // Offset 20 starts peers list (IP 4 bytes, Port 2 bytes)
    let peers_data = &resp[20..];
    let mut peers = Vec::new();

    for chunk in peers_data.chunks(6) {
        if chunk.len() < 6 {
            break;
        }
        let ip = format!("{}.{}.{}.{}", chunk[0], chunk[1], chunk[2], chunk[3]);
        let port = u16::from_be_bytes([chunk[4], chunk[5]]);
        peers.push(format!("{}:{}", ip, port));
    }

    Ok(peers)
}

pub fn parse_torrent_file(path: PathBuf) -> Result<ParsedTorrent, BitTorrentError> {
    let encoded = fs::read(path)?;
    let decoded = decode_bencode(&mut encoded.as_slice())?;

    if let BencodeValue::Dictionary(ref dict) = decoded {
        let tracker_url = match dict.get("announce".as_bytes()) {
            Some(BencodeValue::ByteString(bytes)) => String::from_utf8_lossy(bytes).to_string(),
            _ => return Err(BitTorrentError::MalformedTorrent),
        };

        // Parse announce-list if present (list of lists of tracker URLs)
        let mut tracker_urls = Vec::new();
        if let Some(BencodeValue::List(tiers)) = dict.get(b"announce-list".as_slice()) {
            for tier in tiers {
                if let BencodeValue::List(urls) = tier {
                    for url in urls {
                        if let BencodeValue::ByteString(bytes) = url {
                            tracker_urls.push(String::from_utf8_lossy(bytes).to_string());
                        }
                    }
                }
            }
        }
        // If no announce-list, use the main announce URL
        if tracker_urls.is_empty() {
            tracker_urls.push(tracker_url.clone());
        }

        let info_value = dict
            .get("info".as_bytes())
            .ok_or(BitTorrentError::MalformedTorrent)?;

        let info_struct = TorrentInfo::try_from(info_value)?;

        return Ok(ParsedTorrent {
            tracker_url,
            tracker_urls,
            info: info_struct,
            info_dict: info_value.clone(),
        });
    }

    Err(BitTorrentError::MalformedTorrent)
}

/// Get peers from trackers using raw parameters (reusable for both torrent files and magnet links)
pub async fn get_peers_from_tracker(
    tracker_urls: &[String],
    info_hash: &[u8; 20],
    left: u64,
) -> Result<Vec<String>, Box<dyn Error>> {
    let client = Client::new();

    // Generate a random 20-byte peer ID (prefixed with "-RS0001-" for identification)
    let peer_id_bytes: [u8; 20] = rand::rng().random();
    let peer_id_hex = hex::encode(&peer_id_bytes);

    let url_params = format!(
        "?info_hash={}&peer_id={}&port=6881&uploaded=0&downloaded=0&left={}&compact=1",
        urlencoding::encode_binary(info_hash),
        peer_id_hex,
        left
    );

    // Filter for HTTP/HTTPS trackers
    let http_trackers: Vec<&String> = tracker_urls
        .iter()
        .filter(|url| url.starts_with("http://") || url.starts_with("https://"))
        .collect();

    // Try each HTTP tracker until one succeeds
    let mut last_error: Option<Box<dyn Error>> = None;
    for tracker_url in http_trackers {
        let url = format!("{}{}", tracker_url, url_params);

        match client.get(&url).send().await {
            Ok(response) => match response.bytes().await {
                Ok(response_bytes) => {
                    let mut slice: &[u8] = &response_bytes;
                    match decode_bencode(&mut slice) {
                        Ok(BencodeValue::Dictionary(dict)) => {
                            // Check for tracker error response
                            if let Some(BencodeValue::ByteString(failure)) =
                                dict.get(b"failure reason".as_slice())
                            {
                                last_error = Some(
                                    format!(
                                        "Tracker error: {}",
                                        String::from_utf8_lossy(failure)
                                    )
                                    .into(),
                                );
                                continue;
                            }

                            if let Some(BencodeValue::ByteString(peers)) =
                                dict.get(b"peers".as_slice())
                            {
                                let mut peer_list = Vec::new();
                                for chunk in peers.chunks(6) {
                                    if chunk.len() < 6 {
                                        continue;
                                    }
                                    let ip = format!(
                                        "{}.{}.{}.{}",
                                        chunk[0], chunk[1], chunk[2], chunk[3]
                                    );
                                    let port = u16::from_be_bytes([chunk[4], chunk[5]]);
                                    peer_list.push(format!("{}:{}", ip, port));
                                }
                                return Ok(peer_list);
                            } else {
                                last_error = Some("Tracker response missing 'peers' field".into());
                            }
                        }
                        Ok(_) => {
                            last_error = Some("Tracker response is not a dictionary".into());
                        }
                        Err(e) => {
                            last_error = Some(format!("Failed to decode tracker response: {}", e).into());
                        }
                    }
                }
                Err(e) => last_error = Some(Box::new(e)),
            },
            Err(e) => last_error = Some(Box::new(e)),
        }
    }

    // Try UDP trackers if HTTP failed or weren't available
    let udp_trackers: Vec<&String> = tracker_urls
        .iter()
        .filter(|url| url.starts_with("udp://"))
        .collect();

    for tracker_url in udp_trackers {
        match get_udp_peers(tracker_url, info_hash, &peer_id_bytes, left).await {
            Ok(peers) => return Ok(peers),
            Err(e) => last_error = Some(e),
        }
    }

    // If no trackers worked, return an error
    if let Some(e) = last_error {
        return Err(e);
    }
    Err("No trackers available (HTTP or UDP)".into())
}

pub async fn get_peers(parsed: &ParsedTorrent) -> Result<Vec<String>, Box<dyn Error>> {
    let info_hash_array: [u8; 20] = parsed
        .info_hash()
        .try_into()
        .expect("Hash must be 20 bytes");
    get_peers_from_tracker(&parsed.tracker_urls, &info_hash_array, parsed.info.length as u64).await
}

pub async fn handshake(
    peer_addr: &str,
    info_hash: &[u8; 20],
) -> Result<(TcpStream, [u8; 68]), Box<dyn Error + Send + Sync>> {
    let mut stream = TcpStream::connect(peer_addr).await?;

    let mut message = Vec::with_capacity(68);
    message.push(19);
    message.extend_from_slice(b"BitTorrent protocol");
    // Reserved bytes: byte 5 = 0x10 indicates extension protocol support (BEP 10)
    message.extend_from_slice(&[0, 0, 0, 0, 0, 0x10, 0, 0]);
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

        // Validate message length to prevent malicious allocations
        if msg_len > MAX_MSG_LEN {
            return Err(
                format!("Message length {} exceeds maximum {}", msg_len, MAX_MSG_LEN).into(),
            );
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

/// Reads the next peer message, skipping keep-alive messages (length 0).
async fn read_peer_message(
    stream: &mut TcpStream,
) -> Result<PeerMessage, Box<dyn Error + Send + Sync>> {
    let mut len_buf = [0u8; 4];
    loop {
        stream.read_exact(&mut len_buf).await?;
        let msg_len = u32::from_be_bytes(len_buf) as usize;

        // Skip keep-alive messages (length 0)
        if msg_len == 0 {
            continue;
        }

        // Validate message length to prevent malicious allocations
        if msg_len > MAX_MSG_LEN {
            return Err(
                format!("Message length {} exceeds maximum {}", msg_len, MAX_MSG_LEN).into(),
            );
        }

        let mut buf = vec![0u8; msg_len];
        stream.read_exact(&mut buf).await?;

        return PeerMessage::from_bytes(&buf)
            .map_err(|e| -> Box<dyn Error + Send + Sync> { e.to_string().into() });
    }
}

/// Sets up a peer connection: handshake, bitfield, interested, and unchoke.
/// Returns the ready-to-use stream on success.
pub async fn setup_peer_session(
    peer_addr: &str,
    info_hash: &[u8; 20],
) -> Result<TcpStream, Box<dyn Error + Send + Sync>> {
    let (mut stream, _response) = handshake(peer_addr, info_hash).await?;

    // Wait for Bitfield message, skipping keep-alives and other messages
    loop {
        let received = read_peer_message(&mut stream).await?;
        match received {
            PeerMessage::Bitfield { .. } => break,
            // Skip Have and other informational messages
            PeerMessage::Have { .. } => continue,
            PeerMessage::Choke => continue,
            PeerMessage::Unchoke => continue,
            _ => continue,
        }
    }

    // Send Interested message
    let message = PeerMessage::Interested.to_bytes();
    stream.write_all(&message).await?;

    // Wait for Unchoke message, skipping keep-alives and other messages
    loop {
        let received = read_peer_message(&mut stream).await?;
        match received {
            PeerMessage::Unchoke => break,
            PeerMessage::Choke => {
                // Peer choked us, keep waiting (they might unchoke later)
                continue;
            }
            // Skip Have, Bitfield updates, and other informational messages
            PeerMessage::Have { .. } => continue,
            PeerMessage::Bitfield { .. } => continue,
            _ => continue,
        }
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
    mut work_rx: mpsc::Receiver<u32>,
    retry_tx: mpsc::Sender<u32>,
    done_tx: mpsc::Sender<()>,
    completed_pieces: Arc<Mutex<HashMap<u32, Vec<u8>>>>,
) {
    // Try to set up the peer session
    let mut stream = match setup_peer_session(&peer_addr, &info_hash).await {
        Ok(s) => s,
        Err(e) => {
            eprintln!("Failed to connect to peer {}: {}", peer_addr, e);
            return;
        }
    };

    while let Some(piece_index) = work_rx.recv().await {
        // Check if this piece was already completed by another worker
        {
            let completed = completed_pieces.lock().await;
            if completed.contains_key(&piece_index) {
                continue;
            }
        }

        let piece_length =
            calculate_piece_length(piece_index, num_pieces, total_length, nominal_piece_length);

        // Convert piece_length to u32, re-queue if it somehow exceeds u32::MAX
        let piece_length_u32: u32 = match piece_length.try_into() {
            Ok(len) => len,
            Err(_) => {
                eprintln!(
                    "Piece {} has invalid length {} (exceeds u32::MAX), re-queuing",
                    piece_index, piece_length
                );
                let _ = retry_tx.send(piece_index).await;
                continue;
            }
        };

        // Attempt to download the piece
        match download_piece(&mut stream, piece_index, piece_length_u32).await {
            Ok(piece_data) => {
                // Verify piece hash
                let computed_hash = Sha1::digest(&piece_data);
                let expected_hash = &pieces_hashes[piece_index as usize];

                if computed_hash.as_slice() == expected_hash {
                    // Success! Store the piece and notify
                    let mut completed = completed_pieces.lock().await;
                    if let std::collections::hash_map::Entry::Vacant(e) =
                        completed.entry(piece_index)
                    {
                        e.insert(piece_data);
                        let _ = done_tx.send(()).await;
                    }
                } else {
                    // Hash mismatch, put piece back in queue
                    eprintln!(
                        "Piece {} hash mismatch from peer {}, re-queuing",
                        piece_index, peer_addr
                    );
                    let _ = retry_tx.send(piece_index).await;
                }
            }
            Err(e) => {
                // Download failed, put piece back in queue
                eprintln!(
                    "Failed to download piece {} from peer {}: {}, re-queuing",
                    piece_index, peer_addr, e
                );
                let _ = retry_tx.send(piece_index).await;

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


