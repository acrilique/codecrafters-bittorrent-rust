mod decode;

use decode::{BencodeValue, decode_bencoded_value};

use clap::Parser;
use std::{fs, path::PathBuf};
use thiserror::Error;

#[derive(Debug, Error)] // Added Error derive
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
    tracker_url: BencodeValue,
    length: BencodeValue,
}

fn parse_torrent_file(path: PathBuf) -> Result<ParsedTorrent, BitTorrentError> {
    let encoded = fs::read(path)?;
    let decoded = decode_bencoded_value(&mut encoded.as_slice())?;

    if let BencodeValue::Dictionary(dict) = decoded
        && let Some(tracker_url) = dict.get("announce".as_bytes())
        && let Some(BencodeValue::Dictionary(info)) = dict.get("info".as_bytes())
        && let Some(length) = info.get("length".as_bytes())
    {
        return Ok(ParsedTorrent {
            tracker_url: tracker_url.clone(),
            length: length.clone(),
        });
    }

    Err(BitTorrentError::MalformedTorrent)
}

fn main() {
    let cli = Cli::parse();
    match cli.command.as_str() {
        "decode" => match decode_bencoded_value(&mut cli.input.as_bytes()) {
            Ok(decoded) => println!("{decoded}"),
            Err(e) => eprintln!("Error while decoding: {e}"),
        },
        "info" => match parse_torrent_file(PathBuf::from(cli.input)) {
            Ok(parsed) => {
                if let BencodeValue::ByteString(url) = parsed.tracker_url {
                    println!(
                        "Tracker URL: {}\nLength: {}",
                        String::from_utf8_lossy(url.as_slice()),
                        parsed.length
                    )
                }
            }
            Err(e) => eprintln!("Error parsing torrent file: {e}"),
        },
        _ => eprintln!("unknown command: {:?}", cli.command),
    }
}
