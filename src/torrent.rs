use crate::bencode::{BencodeValue, decode_bencode, encode_bencode};

use iref::Uri;
use rand::Rng;
use reqwest::Client;
use sha1::{Digest, Sha1};
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    fs,
    path::PathBuf,
    sync::Arc,
    time::Duration,
};
use thiserror::Error;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpStream, UdpSocket},
    sync::{Mutex, mpsc},
    time::timeout,
};

#[derive(Debug, Error)]
pub enum BitTorrentError {
    // Bencode errors
    #[error("not a bencoded value")]
    ParseError,

    #[error("unexpected end of bencoded string")]
    UnexpectedEof,

    // Torrent file errors
    #[error("incorrectly formed torrent file")]
    MalformedTorrent,

    #[error("sha1-encoded info hash must be 20 bytes long")]
    InvalidInfoHash,

    // I/O errors
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    // Network/HTTP errors
    #[error("HTTP request failed: {0}")]
    Http(#[from] reqwest::Error),

    // Tracker errors
    #[error("tracker error: {0}")]
    Tracker(String),

    #[error("no trackers available")]
    NoTrackers,

    #[error("no peers available from tracker")]
    NoPeers,

    // Protocol errors
    #[error("protocol error: {0}")]
    Protocol(String),

    #[error("handshake failed: {0}")]
    Handshake(String),

    #[error("message too large: {length} bytes (max: {max})")]
    MessageTooLarge { length: usize, max: usize },

    #[error("peer choked during download")]
    PeerChoked,

    // Piece/download errors
    #[error("piece {index} hash mismatch: expected {expected}, got {got}")]
    HashMismatch {
        index: u32,
        expected: String,
        got: String,
    },

    #[error("piece index {index} out of bounds (total: {total})")]
    PieceOutOfBounds { index: u32, total: usize },

    #[error("missing block at offset {offset} during reassembly")]
    MissingBlock { offset: u32 },

    #[error("download incomplete: got {got}/{expected} pieces")]
    IncompleteDownload { got: usize, expected: usize },

    // Magnet/extension errors
    #[error("invalid magnet URI: {0}")]
    InvalidMagnet(String),

    #[error("peer does not support extensions")]
    NoExtensionSupport,

    #[error("peer does not support ut_metadata extension")]
    NoMetadataSupport,

    #[error("peer did not provide metadata_size")]
    NoMetadataSize,

    #[error("peer rejected metadata request")]
    MetadataRejected,

    #[error("metadata hash mismatch: expected {expected}, got {got}")]
    MetadataHashMismatch { expected: String, got: String },

    // Timeout errors
    #[error("operation timed out: {0}")]
    Timeout(String),

    // Hex decoding errors
    #[error("hex decode error: {0}")]
    HexDecode(#[from] hex::FromHexError),
}

/// Block size for piece downloads (16 KiB)
pub const BLOCK_SIZE: u32 = 16384;
/// Number of concurrent requests to pipeline
pub const PIPELINE_SIZE: usize = 5;
/// Maximum peer message length to prevent malicious allocations (1 MiB)
const MAX_MSG_LEN: usize = 1 << 20;

/// Extension message ID for BEP 10
const EXTENSION_MESSAGE_ID: u8 = 20;
/// Extension handshake ID (always 0)
const EXTENSION_HANDSHAKE_ID: u8 = 0;

/// Result of an extension handshake with a peer
#[derive(Debug)]
pub struct ExtensionHandshakeResult {
    /// The peer's ut_metadata extension ID (if supported)
    pub ut_metadata_id: Option<u8>,
    /// The metadata size reported by the peer (if available)
    pub metadata_size: Option<u64>,
}

pub struct ParsedTorrent {
    pub tracker_url: String,
    pub tracker_urls: Vec<String>,
    pub info: TorrentInfo,
    pub info_dict: BencodeValue,
}

impl ParsedTorrent {
    pub fn from_file(path: PathBuf) -> Result<Self, BitTorrentError> {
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

    pub fn info_hash(&self) -> Vec<u8> {
        Sha1::digest(encode_bencode(&self.info_dict)).to_vec()
    }

    pub fn info_hash_array(&self) -> Result<[u8; 20], BitTorrentError> {
        let result: [u8; 20] = self
            .info_hash()
            .try_into()
            .map_err(|_e| BitTorrentError::InvalidInfoHash)?;
        Ok(result)
    }

    pub async fn get_peers(&self) -> Result<Vec<String>, BitTorrentError> {
        let info_hash_array = self.info_hash_array()?;
        get_peers_from_tracker(
            &self.tracker_urls,
            &info_hash_array,
            self.info.length as u64,
        )
        .await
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

    /// Calculates the piece length for a given piece index
    pub fn piece_length(&self, piece_index: u32) -> u64 {
        calculate_piece_length(
            piece_index,
            self.num_pieces(),
            self.length as u64,
            self.piece_length as u64,
        )
    }
}

/// Calculate piece length given the piece index and torrent metadata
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
    Extension = 20,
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
            20 => Ok(Self::Extension),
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
    /// Extension message (BEP 10) - stored as raw payload for later processing
    Extension {
        ext_msg_id: u8,
        payload: Vec<u8>,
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
            PeerMessageId::Extension => {
                if bytes.len() < 2 {
                    return Err(BitTorrentError::ParseError);
                }
                let ext_msg_id = bytes[1];
                let payload = bytes[2..].to_vec();
                Ok(PeerMessage::Extension {
                    ext_msg_id,
                    payload,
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
            PeerMessage::Extension {
                ext_msg_id,
                payload,
            } => {
                let length = (2 + payload.len()) as u32;
                let mut bytes = length.to_be_bytes().to_vec();
                bytes.push(PeerMessageId::Extension as u8);
                bytes.push(*ext_msg_id);
                bytes.extend(payload);
                bytes
            }
        }
    }
}

pub struct ParsedMagnet {
    pub info_hash: String,
    pub name: Option<String>,
    pub trackers: Vec<String>,
}

impl ParsedMagnet {
    pub fn parse(uri: &str) -> Result<Self, BitTorrentError> {
        let parsed = Uri::new(uri).map_err(|e| BitTorrentError::InvalidMagnet(e.to_string()))?;

        if parsed.scheme().as_str() != "magnet" {
            return Err(BitTorrentError::InvalidMagnet(
                "URI scheme is not 'magnet'".to_string(),
            ));
        }

        let mut info_hash = None;
        let mut name = None;
        let mut trackers = Vec::new();
        for (key, value) in parsed
            .query()
            .ok_or(BitTorrentError::InvalidMagnet(
                "No query parameters found".to_string(),
            ))?
            .as_str()
            .split('&')
            .map(|pair| {
                let mut split = pair.splitn(2, '=');
                (split.next().unwrap_or(""), split.next())
            })
        {
            match key {
                "xt" => {
                    if let Some(v) = value
                        && v.starts_with("urn:btih:")
                    {
                        info_hash = Some(v["urn:btih:".len()..].to_string());
                    }
                }
                "dn" => {
                    if let Some(v) = value {
                        name = Some(v.to_string());
                    }
                }
                "tr" => {
                    if let Some(v) = value {
                        let decoded =
                            urlencoding::decode(v).unwrap_or(std::borrow::Cow::Borrowed(v));
                        trackers.push(decoded.into_owned());
                    }
                }
                _ => {}
            }
        }

        let info_hash = info_hash.ok_or(BitTorrentError::InvalidMagnet(
            "Missing 'xt' parameter with info hash".to_string(),
        ))?;
        Ok(ParsedMagnet {
            info_hash,
            name,
            trackers,
        })
    }

    /// Converts the hex info_hash string to a 20-byte array.
    pub fn info_hash_bytes(&self) -> Result<[u8; 20], BitTorrentError> {
        let bytes = hex::decode(&self.info_hash)?;
        bytes
            .try_into()
            .map_err(|_| BitTorrentError::InvalidMagnet("Info hash must be 20 bytes".to_string()))
    }

    /// Get peers from tracker using the magnet link's info hash and trackers.
    pub async fn get_peers(&self) -> Result<Vec<String>, BitTorrentError> {
        let info_hash_array = self.info_hash_bytes()?;
        get_peers_from_tracker(&self.trackers, &info_hash_array, 999).await
    }

    /// Connects to a peer and performs the handshake.
    /// Returns the session, handshake response, and whether the peer supports extensions.
    pub async fn connect_peer(&self) -> Result<(PeerSession, [u8; 68], bool), BitTorrentError> {
        let info_hash_array = self.info_hash_bytes()?;
        let peers = self.get_peers().await?;
        if peers.is_empty() {
            return Err(BitTorrentError::NoPeers);
        }

        let (session, response) = PeerSession::connect(&peers[0], &info_hash_array).await?;

        // Check if peer supports extensions (reserved byte 5 has bit 0x10 set)
        let reserved_bytes = &response[20..28];
        let supports_extensions = (reserved_bytes[5] & 0x10) != 0;

        Ok((session, response, supports_extensions))
    }

    /// Fetches torrent metadata from peers using the extension protocol.
    /// Returns the session (ready for further use), parsed TorrentInfo, and self.
    pub async fn fetch_metadata(self) -> Result<MagnetMetadataResult, BitTorrentError> {
        let (mut session, _response, supports_extensions) = self.connect_peer().await?;

        if !supports_extensions {
            return Err(BitTorrentError::NoExtensionSupport);
        }

        // Perform extension handshake
        let ext_result = session.extension_handshake().await?;

        let ut_metadata_id = ext_result
            .ut_metadata_id
            .ok_or(BitTorrentError::NoMetadataSupport)?;

        let metadata_size = ext_result
            .metadata_size
            .ok_or(BitTorrentError::NoMetadataSize)?;

        // Fetch all metadata pieces
        let metadata = session
            .fetch_metadata(ut_metadata_id, metadata_size)
            .await?;

        // Validate hash matches the info hash from the magnet link
        let computed_hash = Sha1::digest(&metadata);
        let expected_hash = hex::decode(&self.info_hash)?;
        if computed_hash.as_slice() != expected_hash.as_slice() {
            return Err(BitTorrentError::MetadataHashMismatch {
                expected: self.info_hash.clone(),
                got: hex::encode(computed_hash),
            });
        }

        // Parse the metadata using TorrentInfo
        let info_dict = decode_bencode(&mut metadata.as_slice())?;
        let info = TorrentInfo::try_from(&info_dict)?;

        Ok(MagnetMetadataResult {
            session,
            info,
            parsed_magnet: self,
        })
    }
}

/// Result of fetching metadata via the extension protocol
pub struct MagnetMetadataResult {
    pub session: PeerSession,
    pub info: TorrentInfo,
    pub parsed_magnet: ParsedMagnet,
}

async fn get_udp_peers(
    tracker_url: &str,
    info_hash: &[u8; 20],
    peer_id: &[u8; 20],
    left: u64,
) -> Result<Vec<String>, BitTorrentError> {
    // 1. Parse UDP URL
    let url_part = tracker_url
        .strip_prefix("udp://")
        .ok_or_else(|| BitTorrentError::Tracker("Invalid UDP URL".to_string()))?;
    // Remove any path part (e.g. /announce)
    let host_port = url_part.split('/').next().unwrap_or(url_part);

    // 2. Bind UDP socket
    let socket = UdpSocket::bind("0.0.0.0:0").await?;
    socket.connect(host_port).await?;

    // 3. Connect Request
    let protocol_id: u64 = 0x41727101980;
    let action_connect: u32 = 0;
    let transaction_id: u32 = rand::rng().random();

    let mut connect_req = Vec::with_capacity(16);
    connect_req.extend_from_slice(&protocol_id.to_be_bytes());
    connect_req.extend_from_slice(&action_connect.to_be_bytes());
    connect_req.extend_from_slice(&transaction_id.to_be_bytes());

    socket.send(&connect_req).await?;

    // Wait for response with timeout
    let mut buf = vec![0u8; 1024];
    let (len, _) = timeout(Duration::from_secs(5), socket.recv_from(&mut buf))
        .await
        .map_err(|_| BitTorrentError::Timeout("UDP connect".to_string()))??;

    let resp = &buf[..len];
    if resp.len() < 16 {
        return Err(BitTorrentError::Tracker(
            "Invalid connect response length".to_string(),
        ));
    }

    let action = u32::from_be_bytes(resp[0..4].try_into().unwrap());
    let res_transaction_id = u32::from_be_bytes(resp[4..8].try_into().unwrap());

    if res_transaction_id != transaction_id {
        return Err(BitTorrentError::Tracker(
            "Transaction ID mismatch".to_string(),
        ));
    }
    if action != 0 {
        return Err(BitTorrentError::Tracker(format!(
            "Connect failed with action {}",
            action
        )));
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

    socket.send(&announce_req).await?;

    // Wait for response
    let (len, _) = timeout(Duration::from_secs(5), socket.recv_from(&mut buf))
        .await
        .map_err(|_| BitTorrentError::Timeout("UDP announce".to_string()))??;

    let resp = &buf[..len];
    if resp.len() < 20 {
        return Err(BitTorrentError::Tracker(
            "Invalid announce response length".to_string(),
        ));
    }

    let action = u32::from_be_bytes(resp[0..4].try_into().unwrap());
    let res_transaction_id = u32::from_be_bytes(resp[4..8].try_into().unwrap());

    if res_transaction_id != transaction_id_announce {
        return Err(BitTorrentError::Tracker(
            "Transaction ID mismatch".to_string(),
        ));
    }
    if action != 1 {
        return Err(BitTorrentError::Tracker(format!(
            "Announce failed with action {}",
            action
        )));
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

/// Get peers from trackers using raw parameters (reusable for both torrent files and magnet links)
pub async fn get_peers_from_tracker(
    tracker_urls: &[String],
    info_hash: &[u8; 20],
    left: u64,
) -> Result<Vec<String>, BitTorrentError> {
    let client = Client::new();

    // Generate a random 20-byte peer ID
    let peer_id_bytes: [u8; 20] = rand::rng().random();

    let url_params = format!(
        "?info_hash={}&peer_id={}&port=6881&uploaded=0&downloaded=0&left={}&compact=1",
        urlencoding::encode_binary(info_hash),
        urlencoding::encode_binary(&peer_id_bytes),
        left
    );

    // Filter for HTTP/HTTPS trackers
    let http_trackers: Vec<&String> = tracker_urls
        .iter()
        .filter(|url| url.starts_with("http://") || url.starts_with("https://"))
        .collect();

    // Try each HTTP tracker until one succeeds
    let mut last_error: Option<BitTorrentError> = None;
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
                                last_error = Some(BitTorrentError::Tracker(format!(
                                    "Tracker error: {}",
                                    String::from_utf8_lossy(failure)
                                )));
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
                                last_error = Some(BitTorrentError::Tracker(
                                    "Tracker response missing 'peers' field".to_string(),
                                ));
                            }
                        }
                        Ok(_) => {
                            last_error = Some(BitTorrentError::Tracker(
                                "Tracker response is not a dictionary".to_string(),
                            ));
                        }
                        Err(e) => {
                            last_error = Some(BitTorrentError::Tracker(format!(
                                "Failed to decode tracker response: {}",
                                e
                            )));
                        }
                    }
                }
                Err(e) => last_error = Some(BitTorrentError::Http(e)),
            },
            Err(e) => last_error = Some(BitTorrentError::Http(e)),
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
    Err(BitTorrentError::NoTrackers)
}

/// A peer session wrapping a TCP connection with BitTorrent protocol state.
pub struct PeerSession {
    stream: TcpStream,
    #[allow(dead_code)]
    info_hash: [u8; 20],
    peer_id: [u8; 20],
}

impl PeerSession {
    /// Connects to a peer and performs the handshake.
    /// Returns the session and the full 68-byte handshake response.
    pub async fn connect(
        peer_addr: &str,
        info_hash: &[u8; 20],
    ) -> Result<(Self, [u8; 68]), BitTorrentError> {
        let mut stream = TcpStream::connect(peer_addr).await?;

        let mut message = Vec::with_capacity(68);
        message.push(19);
        message.extend_from_slice(b"BitTorrent protocol");
        // Reserved bytes: byte 5 = 0x10 indicates extension protocol support (BEP 10)
        message.extend_from_slice(&[0, 0, 0, 0, 0, 0x10, 0, 0]);
        message.extend_from_slice(info_hash);
        message.extend_from_slice(&rand::rng().random::<[u8; 20]>()); // Our Peer ID

        stream.write_all(&message).await?;

        let mut response = [0u8; 68];
        stream.read_exact(&mut response).await?;

        if &response[28..48] != info_hash {
            return Err(BitTorrentError::Handshake("info_hash mismatch".to_string()));
        }

        let mut peer_id = [0u8; 20];
        peer_id.copy_from_slice(&response[48..68]);

        let session = Self {
            stream,
            info_hash: *info_hash,
            peer_id,
        };

        Ok((session, response))
    }

    /// Creates a ready-to-use session: handshake, bitfield, interested, and unchoke.
    pub async fn new(peer_addr: &str, info_hash: &[u8; 20]) -> Result<Self, BitTorrentError> {
        let (mut session, _response) = Self::connect(peer_addr, info_hash).await?;

        // Wait for Bitfield message, skipping keep-alives and other messages
        loop {
            let received = session.read_message().await?;
            match received {
                PeerMessage::Bitfield { .. } => break,
                PeerMessage::Have { .. } => continue,
                PeerMessage::Choke => continue,
                PeerMessage::Unchoke => continue,
                _ => continue,
            }
        }

        // Send Interested message
        session.send_message(&PeerMessage::Interested).await?;

        // Wait for Unchoke message
        loop {
            let received = session.read_message().await?;
            match received {
                PeerMessage::Unchoke => break,
                PeerMessage::Choke => continue,
                PeerMessage::Have { .. } => continue,
                PeerMessage::Bitfield { .. } => continue,
                _ => continue,
            }
        }

        Ok(session)
    }

    /// Returns the peer's ID from the handshake.
    pub fn peer_id(&self) -> &[u8; 20] {
        &self.peer_id
    }

    /// Returns the info hash for this session.
    #[allow(dead_code)]
    pub fn info_hash(&self) -> &[u8; 20] {
        &self.info_hash
    }

    /// Returns a mutable reference to the underlying stream.
    #[allow(dead_code)]
    pub fn stream_mut(&mut self) -> &mut TcpStream {
        &mut self.stream
    }

    /// Sends a peer message.
    pub async fn send_message(&mut self, msg: &PeerMessage) -> Result<(), BitTorrentError> {
        self.stream.write_all(&msg.to_bytes()).await?;
        Ok(())
    }

    /// Reads the next peer message, skipping keep-alive messages.
    pub async fn read_message(&mut self) -> Result<PeerMessage, BitTorrentError> {
        let mut len_buf = [0u8; 4];
        loop {
            self.stream.read_exact(&mut len_buf).await?;
            let msg_len = u32::from_be_bytes(len_buf) as usize;

            if msg_len == 0 {
                continue; // Skip keep-alive
            }

            if msg_len > MAX_MSG_LEN {
                return Err(BitTorrentError::MessageTooLarge {
                    length: msg_len,
                    max: MAX_MSG_LEN,
                });
            }

            let mut buf = vec![0u8; msg_len];
            self.stream.read_exact(&mut buf).await?;

            return PeerMessage::from_bytes(&buf);
        }
    }

    /// Downloads a piece from the peer.
    pub async fn download_piece(
        &mut self,
        piece_index: u32,
        piece_length: u32,
    ) -> Result<Vec<u8>, BitTorrentError> {
        // Pre-calculate all blocks needed for this piece
        let mut pending_requests: VecDeque<(u32, u32)> = VecDeque::new();
        let mut offset: u32 = 0;
        while offset < piece_length {
            let req_length = std::cmp::min(BLOCK_SIZE, piece_length - offset);
            pending_requests.push_back((offset, req_length));
            offset += req_length;
        }

        let mut outstanding: HashSet<u32> = HashSet::new();
        let mut received_blocks: HashMap<u32, Vec<u8>> = HashMap::new();

        // Send initial burst of requests (up to PIPELINE_SIZE)
        while outstanding.len() < PIPELINE_SIZE && !pending_requests.is_empty() {
            let (begin, length) = pending_requests.pop_front().unwrap();
            self.send_message(&PeerMessage::Request {
                index: piece_index,
                begin,
                length,
            })
            .await?;
            outstanding.insert(begin);
        }

        // Receive responses and keep pipeline full
        while !outstanding.is_empty() {
            let received = self.read_message().await?;
            match received {
                PeerMessage::Piece {
                    index,
                    begin,
                    block,
                } => {
                    if index != piece_index {
                        return Err(BitTorrentError::Protocol(
                            "Received piece for wrong index".to_string(),
                        ));
                    }
                    if !outstanding.remove(&begin) {
                        return Err(BitTorrentError::Protocol(
                            "Received unexpected block".to_string(),
                        ));
                    }
                    received_blocks.insert(begin, block);

                    // Immediately send next request to keep pipeline full
                    if let Some((next_begin, next_length)) = pending_requests.pop_front() {
                        self.send_message(&PeerMessage::Request {
                            index: piece_index,
                            begin: next_begin,
                            length: next_length,
                        })
                        .await?;
                        outstanding.insert(next_begin);
                    }
                }
                PeerMessage::Choke => {
                    return Err(BitTorrentError::PeerChoked);
                }
                _ => continue,
            }
        }

        // Reassemble piece data in correct order
        let mut piece_data = Vec::with_capacity(piece_length as usize);
        offset = 0;
        while offset < piece_length {
            let block = received_blocks
                .remove(&offset)
                .ok_or(BitTorrentError::MissingBlock { offset })?;
            offset += block.len() as u32;
            piece_data.extend(block);
        }

        Ok(piece_data)
    }

    /// Reads a raw message from the stream (length prefix + payload).
    /// Returns None for keep-alive messages.
    pub async fn read_raw_message(&mut self) -> Result<Option<Vec<u8>>, BitTorrentError> {
        let mut len_buf = [0u8; 4];
        self.stream.read_exact(&mut len_buf).await?;
        let msg_len = u32::from_be_bytes(len_buf) as usize;

        if msg_len == 0 {
            return Ok(None); // Keep-alive
        }

        if msg_len > MAX_MSG_LEN {
            return Err(BitTorrentError::MessageTooLarge {
                length: msg_len,
                max: MAX_MSG_LEN,
            });
        }

        let mut buf = vec![0u8; msg_len];
        self.stream.read_exact(&mut buf).await?;
        Ok(Some(buf))
    }

    /// Sends an extension message.
    pub async fn send_extension_message(
        &mut self,
        ext_msg_id: u8,
        payload: &[u8],
    ) -> Result<(), BitTorrentError> {
        let msg_len = (2 + payload.len()) as u32;
        let mut msg = msg_len.to_be_bytes().to_vec();
        msg.push(EXTENSION_MESSAGE_ID);
        msg.push(ext_msg_id);
        msg.extend(payload);
        self.stream.write_all(&msg).await?;
        Ok(())
    }

    /// Performs the extension handshake (BEP 10).
    /// Returns the peer's extension capabilities.
    pub async fn extension_handshake(
        &mut self,
    ) -> Result<ExtensionHandshakeResult, BitTorrentError> {
        // Build extension handshake payload: {"m": {"ut_metadata": 1}}
        let mut m_dict = BTreeMap::new();
        m_dict.insert(b"ut_metadata".to_vec(), BencodeValue::Integer(1));

        let mut ext_handshake = BTreeMap::new();
        ext_handshake.insert(b"m".to_vec(), BencodeValue::Dictionary(m_dict));

        let payload = encode_bencode(&BencodeValue::Dictionary(ext_handshake));

        // Send extension handshake (ext_msg_id = 0)
        self.send_extension_message(EXTENSION_HANDSHAKE_ID, &payload)
            .await?;

        // Read messages until we get the extension handshake response
        loop {
            let Some(msg_buf) = self.read_raw_message().await? else {
                continue; // Skip keep-alive
            };

            // Check if it's an extension message (ID 20) with handshake (ext ID 0)
            if msg_buf.len() >= 2
                && msg_buf[0] == EXTENSION_MESSAGE_ID
                && msg_buf[1] == EXTENSION_HANDSHAKE_ID
            {
                // Parse the bencoded dictionary
                let mut payload_slice: &[u8] = &msg_buf[2..];
                let ext_dict = decode_bencode(&mut payload_slice)?;

                let mut result = ExtensionHandshakeResult {
                    ut_metadata_id: None,
                    metadata_size: None,
                };

                if let BencodeValue::Dictionary(dict) = ext_dict {
                    // Extract the peer's ut_metadata extension ID
                    if let Some(BencodeValue::Dictionary(m_dict)) = dict.get(b"m".as_slice())
                        && let Some(BencodeValue::Integer(ut_metadata_id)) =
                            m_dict.get(b"ut_metadata".as_slice())
                    {
                        result.ut_metadata_id = Some(*ut_metadata_id as u8);
                    }
                    // Extract metadata_size if present
                    if let Some(BencodeValue::Integer(size)) = dict.get(b"metadata_size".as_slice())
                    {
                        result.metadata_size = Some(*size as u64);
                    }
                }

                return Ok(result);
            }
            // Other message types (like bitfield), skip and continue
        }
    }

    /// Sends a metadata request message for a specific piece.
    pub async fn send_metadata_request(
        &mut self,
        peer_metadata_id: u8,
        piece: u32,
    ) -> Result<(), BitTorrentError> {
        // Build the bencoded dictionary: {'msg_type': 0, 'piece': <piece>}
        let mut request_dict = BTreeMap::new();
        request_dict.insert(b"msg_type".to_vec(), BencodeValue::Integer(0)); // 0 = request
        request_dict.insert(b"piece".to_vec(), BencodeValue::Integer(piece as i64));

        let payload = encode_bencode(&BencodeValue::Dictionary(request_dict));

        // Send extension message with peer's metadata extension ID
        self.send_extension_message(peer_metadata_id, &payload)
            .await?;

        Ok(())
    }

    /// Receives a metadata data message and returns the piece index and raw metadata bytes.
    /// The caller should validate the hash and parse the info dictionary.
    pub async fn receive_metadata(&mut self) -> Result<(u32, Vec<u8>), BitTorrentError> {
        // Our metadata extension ID is always 1 (as we sent in the extension handshake)
        const OUR_METADATA_ID: u8 = 1;

        loop {
            let Some(msg_buf) = self.read_raw_message().await? else {
                continue; // Skip keep-alive
            };

            // Check if it's an extension message (ID 20) with our metadata ID
            if msg_buf.len() >= 2
                && msg_buf[0] == EXTENSION_MESSAGE_ID
                && msg_buf[1] == OUR_METADATA_ID
            {
                // Parse the bencoded dictionary header to find where metadata starts
                let payload = &msg_buf[2..];
                let mut payload_slice: &[u8] = payload;
                let header_dict = decode_bencode(&mut payload_slice)?;

                // payload_slice now points to the remaining bytes (metadata content)
                let metadata_start = payload.len() - payload_slice.len();
                let metadata = payload[metadata_start..].to_vec();

                // Validate it's a data message (msg_type = 1) and extract piece index
                if let BencodeValue::Dictionary(dict) = header_dict
                    && let Some(BencodeValue::Integer(msg_type)) = dict.get(b"msg_type".as_slice())
                {
                    if *msg_type == 1 {
                        // msg_type 1 = data message
                        let piece_index = dict
                            .get(b"piece".as_slice())
                            .and_then(|v| match v {
                                BencodeValue::Integer(i) => Some(*i as u32),
                                _ => None,
                            })
                            .ok_or(BitTorrentError::Protocol(
                                "Missing piece index in metadata response".to_string(),
                            ))?;
                        return Ok((piece_index, metadata));
                    } else if *msg_type == 2 {
                        // msg_type 2 = reject
                        return Err(BitTorrentError::MetadataRejected);
                    }
                }
            }
            // Other message types, skip and continue
        }
    }

    /// Fetches all metadata pieces and returns the complete metadata.
    /// Uses the metadata_size from the extension handshake to determine
    /// how many 16KiB pieces to request. Uses pipelining for efficiency.
    pub async fn fetch_metadata(
        &mut self,
        peer_metadata_id: u8,
        metadata_size: u64,
    ) -> Result<Vec<u8>, BitTorrentError> {
        const METADATA_PIECE_SIZE: u64 = 16384; // 16 KiB per BEP 9

        let num_pieces = metadata_size.div_ceil(METADATA_PIECE_SIZE) as u32;

        // For single piece, just do a simple request-response
        if num_pieces == 1 {
            self.send_metadata_request(peer_metadata_id, 0).await?;
            let (_, piece_data) = self.receive_metadata().await?;
            let mut metadata = piece_data;
            metadata.truncate(metadata_size as usize);
            return Ok(metadata);
        }

        // Use pipelining for multiple pieces
        let mut pending_requests: VecDeque<u32> = (0..num_pieces).collect();
        let mut outstanding: HashSet<u32> = HashSet::new();
        let mut received_pieces: HashMap<u32, Vec<u8>> = HashMap::new();

        // Send initial burst of requests (up to PIPELINE_SIZE)
        while outstanding.len() < PIPELINE_SIZE && !pending_requests.is_empty() {
            let piece = pending_requests.pop_front().unwrap();
            self.send_metadata_request(peer_metadata_id, piece).await?;
            outstanding.insert(piece);
        }

        // Receive responses and keep pipeline full
        while !outstanding.is_empty() {
            let (piece_index, piece_data) = self.receive_metadata().await?;

            if !outstanding.remove(&piece_index) {
                return Err(BitTorrentError::Protocol(format!(
                    "Received unexpected metadata piece {}",
                    piece_index
                )));
            }
            received_pieces.insert(piece_index, piece_data);

            // Immediately send next request to keep pipeline full
            if let Some(next_piece) = pending_requests.pop_front() {
                self.send_metadata_request(peer_metadata_id, next_piece)
                    .await?;
                outstanding.insert(next_piece);
            }
        }

        // Reassemble metadata in correct order
        let mut metadata = Vec::with_capacity(metadata_size as usize);
        for piece in 0..num_pieces {
            let piece_data = received_pieces.remove(&piece).ok_or_else(|| {
                BitTorrentError::Protocol(format!("Missing metadata piece {}", piece))
            })?;
            metadata.extend_from_slice(&piece_data);
        }

        // Truncate to exact metadata_size (last piece may have padding)
        metadata.truncate(metadata_size as usize);

        Ok(metadata)
    }
}

/// Shared context for all peer workers (immutable data)
pub struct SharedDownloadContext {
    pub info_hash: [u8; 20],
    pub pieces_hashes: Arc<Vec<[u8; 20]>>,
    pub num_pieces: usize,
    pub total_length: u64,
    pub nominal_piece_length: u64,
    pub completed_pieces: Arc<Mutex<HashMap<u32, Vec<u8>>>>,
}

impl SharedDownloadContext {
    pub fn from_torrent(torrent: PathBuf) -> Result<Self, BitTorrentError> {
        Ok(Self::from_parsed_torrent(&ParsedTorrent::from_file(
            torrent,
        )?)?)
    }

    pub fn from_parsed_torrent(parsed: &ParsedTorrent) -> Result<Self, BitTorrentError> {
        Ok(Self {
            info_hash: parsed.info_hash_array()?,
            pieces_hashes: Arc::new(parsed.info.pieces.clone()),
            num_pieces: parsed.info.num_pieces(),
            total_length: parsed.info.length as u64,
            nominal_piece_length: parsed.info.piece_length as u64,
            completed_pieces: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    pub fn from_info(info: &TorrentInfo, info_hash: [u8; 20]) -> Self {
        Self {
            info_hash,
            pieces_hashes: Arc::new(info.pieces.clone()),
            num_pieces: info.num_pieces(),
            total_length: info.length as u64,
            nominal_piece_length: info.piece_length as u64,
            completed_pieces: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Downloads all pieces using the provided peers.
    /// Returns the assembled file data.
    pub async fn download_all(
        self: Arc<Self>,
        peers: Vec<String>,
    ) -> Result<Vec<u8>, BitTorrentError> {
        let num_pieces = self.num_pieces;

        let (retry_tx, mut retry_rx) = mpsc::channel::<u32>(num_pieces);
        let (done_tx, mut done_rx) = mpsc::channel::<()>(num_pieces);

        let (worker_txs, handles) =
            Self::spawn_peer_workers(peers, Arc::clone(&self), retry_tx.clone(), done_tx.clone());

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
                let (next_idx, success) =
                    Self::try_assign_piece(piece_index, &worker_txs, worker_idx).await;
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
                            Self::try_assign_piece(piece_index, &worker_txs, worker_idx).await;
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
        let distributor_result = distributor_handle
            .await
            .unwrap_or_else(|e| Err(e.to_string()));

        for handle in handles {
            if let Err(e) = handle.await {
                eprintln!("Worker error: {}", e);
            }
        }

        // Propagate distributor error before attempting assembly
        if let Err(e) = distributor_result {
            return Err(BitTorrentError::Protocol(format!(
                "Distributor error: {}",
                e
            )));
        }

        let completed = self.completed_pieces.lock().await;
        Self::assemble_pieces(&completed, self.num_pieces, self.total_length)
    }

    /// Try to assign a piece to any available worker in round-robin fashion.
    /// Returns the next worker index to try and whether assignment succeeded.
    async fn try_assign_piece(
        piece_index: u32,
        worker_txs: &[mpsc::Sender<u32>],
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
        retry_tx: mpsc::Sender<u32>,
        done_tx: mpsc::Sender<()>,
    ) -> (Vec<mpsc::Sender<u32>>, Vec<tokio::task::JoinHandle<()>>) {
        let mut worker_txs = Vec::new();
        let mut handles = Vec::new();

        for peer_addr in peers {
            let (work_tx, work_rx) = mpsc::channel::<u32>(32);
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
    ) -> Result<Vec<u8>, BitTorrentError> {
        if completed.len() != num_pieces {
            return Err(BitTorrentError::IncompleteDownload {
                got: completed.len(),
                expected: num_pieces,
            });
        }

        let mut full_data = Vec::with_capacity(total_length as usize);
        for piece_index in 0..num_pieces as u32 {
            let piece_data = completed.get(&piece_index).ok_or_else(|| {
                BitTorrentError::Protocol(format!("Missing piece {}", piece_index))
            })?;
            full_data.extend_from_slice(piece_data);
        }
        Ok(full_data)
    }
}

/// Context containing all the data needed by a peer worker
pub struct PeerWorkerContext {
    pub peer_addr: String,
    pub shared: Arc<SharedDownloadContext>,
    pub work_rx: mpsc::Receiver<u32>,
    pub retry_tx: mpsc::Sender<u32>,
    pub done_tx: mpsc::Sender<()>,
}

/// Worker that downloads pieces from a single peer
pub async fn peer_worker(mut ctx: PeerWorkerContext) {
    // Try to set up the peer session
    let mut session = match PeerSession::new(&ctx.peer_addr, &ctx.shared.info_hash).await {
        Ok(s) => s,
        Err(e) => {
            eprintln!("Failed to connect to peer {}: {}", ctx.peer_addr, e);
            return;
        }
    };

    while let Some(piece_index) = ctx.work_rx.recv().await {
        // Check if this piece was already completed by another worker
        {
            let completed = ctx.shared.completed_pieces.lock().await;
            if completed.contains_key(&piece_index) {
                continue;
            }
        }

        // Calculate piece length
        let piece_length = calculate_piece_length(
            piece_index,
            ctx.shared.num_pieces,
            ctx.shared.total_length,
            ctx.shared.nominal_piece_length,
        );

        // Convert piece_length to u32, re-queue if it somehow exceeds u32::MAX
        let piece_length_u32: u32 = match piece_length.try_into() {
            Ok(len) => len,
            Err(_) => {
                eprintln!(
                    "Piece {} has invalid length {} (exceeds u32::MAX), re-queuing",
                    piece_index, piece_length
                );
                let _ = ctx.retry_tx.send(piece_index).await;
                continue;
            }
        };

        // Attempt to download the piece
        match session.download_piece(piece_index, piece_length_u32).await {
            Ok(piece_data) => {
                // Verify piece hash
                let computed_hash = Sha1::digest(&piece_data);
                let expected_hash = &ctx.shared.pieces_hashes[piece_index as usize];

                if computed_hash.as_slice() == expected_hash {
                    // Success! Store the piece and notify
                    let mut completed = ctx.shared.completed_pieces.lock().await;
                    if let std::collections::hash_map::Entry::Vacant(e) =
                        completed.entry(piece_index)
                    {
                        e.insert(piece_data);
                        let _ = ctx.done_tx.send(()).await;
                    }
                } else {
                    // Hash mismatch, put piece back in queue
                    eprintln!(
                        "Piece {} hash mismatch from peer {}, re-queuing",
                        piece_index, ctx.peer_addr
                    );
                    let _ = ctx.retry_tx.send(piece_index).await;
                }
            }
            Err(e) => {
                // Download failed, put piece back in queue
                eprintln!(
                    "Failed to download piece {} from peer {}: {}, re-queuing",
                    piece_index, ctx.peer_addr, e
                );
                let _ = ctx.retry_tx.send(piece_index).await;

                // Try to reconnect
                match PeerSession::new(&ctx.peer_addr, &ctx.shared.info_hash).await {
                    Ok(s) => session = s,
                    Err(_) => {
                        // Can't reconnect, worker exits
                        return;
                    }
                }
            }
        }
    }
}
