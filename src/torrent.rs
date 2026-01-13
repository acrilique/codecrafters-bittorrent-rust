use crate::BitTorrentError;
use crate::bencode::{BencodeValue, decode_bencode, encode_bencode};

use sha1::{Digest, Sha1};
use std::fs;
use std::path::PathBuf;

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
