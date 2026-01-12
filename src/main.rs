mod bencode;
mod torrent;

use bencode::{BencodeValue, decode_bencode};
use torrent::parse_torrent_file;

use clap::{Parser, Subcommand};
use rand::Rng;
use reqwest::Client;
use std::{error::Error, path::PathBuf};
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
}

fn decode(input: String) -> Result<(), Box<dyn Error>> {
    match decode_bencode(&mut input.as_bytes()) {
        Ok(decoded) => println!("{decoded}"),
        Err(e) => eprintln!("Error while decoding: {e}"),
    }
    Ok(())
}

fn info(path: PathBuf) -> Result<(), Box<dyn Error>> {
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

async fn peers(path: PathBuf) -> Result<(), Box<dyn Error>> {
    match parse_torrent_file(path) {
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
            let decoded = match decode_bencode(&mut slice) {
                Ok(v) => v,
                Err(e) => {
                    eprintln!("Failed to decode tracker response: {e}");
                    eprintln!("Raw response: {}", String::from_utf8_lossy(&response_bytes));
                    return Err(e.into());
                }
            };
            if let BencodeValue::Dictionary(decoded) = decoded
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
    }
    Ok(())
}

async fn handshake(path: PathBuf, peer: String) -> Result<(), Box<dyn Error>> {
    match parse_torrent_file(path) {
        Ok(parsed) => {
            let mut message: Vec<u8> = vec![];
            message.push(19); // length of "BitTorrent protocol"
            message.extend_from_slice(b"BitTorrent protocol");
            message.extend_from_slice(&[0u8; 8]); // reserved bytes
            message.extend_from_slice(&parsed.info_hash());
            message.extend_from_slice(&rand::rng().random::<[u8; 20]>());

            let mut stream = TcpStream::connect(peer).await?;
            stream.write_all(&message).await?;
            let mut response = [0u8; 68];
            stream.read_exact(&mut response).await?;

            let peer_id = &response[48..68];
            println!("Peer ID: {}", hex::encode(peer_id));
        }
        Err(e) => eprintln!("Error parsing torrent file: {e}"),
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let cli = Cli::parse();
    match cli.command {
        Command::Decode { input } => decode(input)?,
        Command::Info { path } => info(path)?,
        Command::Peers { path } => peers(path).await?,
        Command::Handshake { path, peer } => handshake(path, peer).await?,
    }
    Ok(())
}
