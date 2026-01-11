mod bencode;

use bencode::{BencodeValue, decode_bencode};

use clap::Parser;
use sha1::{Digest, Sha1};
use std::{fs, path::PathBuf};
use thiserror::Error;

use crate::bencode::encode_bencode;

#[derive(Debug, Error)]
enum BitTorrentError {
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
struct Cli {
    command: String,
    input: String,
}

struct ParsedTorrent {
    tracker_url: String,
    info: TorrentInfo,
    info_dict: BencodeValue,
}

struct TorrentInfo {
    length: i64,
    name: String,
    piece_length: i64,
    pieces: Vec<u8>,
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

fn parse_torrent_file(path: PathBuf) -> Result<ParsedTorrent, BitTorrentError> {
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

fn main() {
    let cli = Cli::parse();
    match cli.command.as_str() {
        "decode" => match decode_bencode(&mut cli.input.as_bytes()) {
            Ok(decoded) => println!("{decoded}"),
            Err(e) => eprintln!("Error while decoding: {e}"),
        },
        "info" => match parse_torrent_file(PathBuf::from(cli.input)) {
            Ok(parsed) => {
                println!(
                    "Tracker URL: {}\nLength: {}\nInfo Hash: {:x}",
                    parsed.tracker_url,
                    parsed.info.length,
                    Sha1::digest(encode_bencode(&parsed.info_dict))
                )
            }
            Err(e) => eprintln!("Error parsing torrent file: {e}"),
        },
        _ => eprintln!("unknown command: {:?}", cli.command),
    }
}
