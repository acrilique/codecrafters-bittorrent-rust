mod bencode;
mod torrent;

use bencode::{decode_bencode, encode_bencode};
use torrent::parse_torrent_file;

use clap::{Parser, Subcommand};
use sha1::{Digest, Sha1};
use std::path::PathBuf;
use thiserror::Error;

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
}

fn main() {
    let cli = Cli::parse();
    match cli.command {
        Command::Decode { input } => match decode_bencode(&mut input.as_bytes()) {
            Ok(decoded) => println!("{decoded}"),
            Err(e) => eprintln!("Error while decoding: {e}"),
        },
        Command::Info { path } => match parse_torrent_file(path) {
            Ok(parsed) => {
                println!(
                    "Tracker URL: {}\nLength: {}\nInfo Hash: {:x}\nPiece Length: {}\nPiece Hashes: ",
                    parsed.tracker_url,
                    parsed.info.length,
                    Sha1::digest(encode_bencode(&parsed.info_dict)),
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
    }
}
