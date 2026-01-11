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
    name: String,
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
