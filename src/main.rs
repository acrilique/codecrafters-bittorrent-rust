mod bencode;
mod torrent;

use bencode::decode_bencode;
use torrent::parse_torrent_file;

use clap::{Parser, Subcommand};
use reqwest::Client;
use std::path::PathBuf;
use thiserror::Error;

use crate::bencode::BencodeValue;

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
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    match cli.command {
        Command::Decode { input } => match decode_bencode(&mut input.as_bytes()) {
            Ok(decoded) => println!("{decoded}"),
            Err(e) => eprintln!("Error while decoding: {e}"),
        },
        Command::Info { path } => match parse_torrent_file(path) {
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
        },
        Command::Peers { path } => match parse_torrent_file(path) {
            Ok(parsed) => {
                let url = format!(
                    "{}?info_hash={}&peer_id=cringe_for_wayoming_&port=6881&uploaded=0&downloaded=0&left={}&compact=1",
                    parsed.tracker_url,
                    urlencode_bytes(&parsed.info_hash()),
                    parsed.info.length
                );

                let client = Client::new();
                let response = client.get(url).send().await?;
                let response_bytes = response.bytes().await?;
                let mut slice: &[u8] = &response_bytes;
                if let BencodeValue::Dictionary(decoded) = decode_bencode(&mut slice)?
                    && let Some(BencodeValue::ByteString(peers)) = decoded.get(b"peers".as_slice())
                {
                    for chunk in peers.chunks(6) {
                        let ip = format!("{}.{}.{}.{}", chunk[0], chunk[1], chunk[2], chunk[3]);
                        let port = ((chunk[4] as u16) << 8) | (chunk[5] as u16);
                        println!("{}:{}", ip, port);
                    }
                } else {
                    eprintln!("Contents of tracker response are invalid.");
                }
            }
            Err(e) => eprintln!("Error parsing torrent file: {e}"),
        },
    }

    Ok(())
}
