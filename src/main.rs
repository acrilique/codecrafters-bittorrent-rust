mod bencode;
mod download;
mod error;
mod peer;
mod torrent;
mod tracker;
mod types;

use bencode::decode_bencode;
use download::SharedDownloadContext;
use error::BitTorrentError;
use peer::{PeerMessage, PeerSession};
use torrent::{MagnetMetadataResult, ParsedMagnet, ParsedTorrent, TorrentSource};
use types::PeerAddr;

use clap::{Parser, Subcommand};
use sha1::{Digest, Sha1};
use std::{path::PathBuf, sync::Arc, time::Duration};
use tokio::time::timeout;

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
    /// Download a torrent piece
    #[command(name = "download_piece")]
    DownloadPiece {
        /// Output file path
        #[arg(long = "output", short = 'o')]
        output: Option<PathBuf>,
        /// Torrent file
        path: PathBuf,
        /// Piece index to be downloaded
        piece_index: u32,
    },
    /// Download a torrent file
    Download {
        /// Output file path
        #[arg(long = "output", short = 'o')]
        output: Option<PathBuf>,
        /// Torrent file
        path: PathBuf,
    },
    /// Parse a magnet URI
    #[command(name = "magnet_parse")]
    MagnetParse {
        /// Magnet URI string
        uri: String,
    },
    /// Perform the peer handshake using a magnet URI
    #[command(name = "magnet_handshake")]
    MagnetHandshake {
        /// Magnet URI string
        uri: String,
    },
    /// Fetch torrent metadata from a magnet URI
    #[command(name = "magnet_info")]
    MagnetInfo {
        /// Magnet URI string
        uri: String,
    },
    /// Download a piece using a magnet link
    #[command(name = "magnet_download_piece")]
    MagnetDownloadPiece {
        /// Output file path
        #[arg(long = "output", short = 'o')]
        output: Option<PathBuf>,
        /// Magnet URI string
        uri: String,
        /// Piece index to be downloaded
        piece_index: u32,
    },
    /// Download a file using a magnet link
    #[command(name = "magnet_download")]
    MagnetDownload {
        /// Output file path
        #[arg(long = "output", short = 'o')]
        output: Option<PathBuf>,
        /// Magnet URI string
        uri: String,
    },
}

fn handle_decode(input: String) -> Result<(), BitTorrentError> {
    match decode_bencode(&mut input.as_bytes()) {
        Ok(decoded) => println!("{decoded}"),
        Err(e) => eprintln!("Error while decoding: {e}"),
    }
    Ok(())
}

fn handle_info(path: PathBuf) -> Result<(), BitTorrentError> {
    match ParsedTorrent::from_file(path) {
        Ok(parsed) => {
            println!(
                "Tracker URL: {}\nLength: {}\nInfo Hash: {}\nPiece Length: {}\nPiece Hashes: ",
                parsed.tracker_url,
                parsed.info.length,
                parsed.compute_info_hash(),
                parsed.info.piece_length,
            );
            for piece_hash in &parsed.info.pieces {
                println!("{}", hex::encode(piece_hash));
            }
        }
        Err(e) => eprintln!("Error parsing torrent file: {e}"),
    }
    Ok(())
}

async fn handle_peers(path: PathBuf) -> Result<(), BitTorrentError> {
    let parsed = ParsedTorrent::from_file(path)?;
    let peers = parsed.get_peers().await?;
    for peer in peers {
        println!("{}", peer);
    }
    Ok(())
}

async fn handle_handshake(path: PathBuf, peer: String) -> Result<(), BitTorrentError> {
    let parsed = ParsedTorrent::from_file(path)?;
    let peer_addr: PeerAddr = peer.parse()?;
    let (session, _response) = PeerSession::connect(
        &peer_addr,
        &parsed.compute_info_hash(),
        parsed.info.num_pieces(),
    )
    .await?;
    println!("Peer ID: {}", session.peer_id());
    Ok(())
}

async fn handle_download_piece(
    output: Option<PathBuf>,
    path: PathBuf,
    piece_index: u32,
) -> Result<(), BitTorrentError> {
    let parsed = ParsedTorrent::from_file(path)?;

    if piece_index as usize >= parsed.info.num_pieces() {
        return Err(BitTorrentError::PieceOutOfBounds {
            index: piece_index,
            total: parsed.info.num_pieces(),
        });
    }

    let peers = parsed.get_peers().await?;
    if peers.is_empty() {
        return Err(BitTorrentError::NoPeers);
    }

    let mut session = PeerSession::ready_to_download(
        &peers[0],
        &parsed.compute_info_hash(),
        parsed.info.num_pieces(),
    )
    .await?;

    let piece_length: u32 = parsed
        .info
        .piece_length(piece_index)
        .try_into()
        .expect("piece_length exceeds u32::MAX");

    let piece_data = session.download_piece(piece_index, piece_length).await?;

    // Verify piece hash
    let computed_hash = Sha1::digest(&piece_data);
    let expected_hash = &parsed.info.pieces[piece_index as usize];
    if computed_hash.as_slice() != expected_hash {
        return Err(BitTorrentError::HashMismatch {
            index: piece_index,
            expected: hex::encode(expected_hash),
            got: hex::encode(computed_hash),
        });
    }

    if let Some(output_path) = output {
        tokio::fs::write(output_path, &piece_data).await?;
        println!("Piece {} written to file", piece_index);
    } else {
        println!(
            "Downloaded piece {} ({} bytes)",
            piece_index,
            piece_data.len()
        );
    }

    Ok(())
}

async fn handle_download(output: Option<PathBuf>, path: PathBuf) -> Result<(), BitTorrentError> {
    let path_display = path.display().to_string();
    let parsed = ParsedTorrent::from_file(path)?;
    let shared = Arc::new(SharedDownloadContext::from_parsed_torrent(&parsed)?);
    let peers = parsed.get_peers().await?;

    let full_data = shared.download_all(peers).await?;

    let output_path = output.unwrap_or_else(|| PathBuf::from(&parsed.info.name));
    tokio::fs::write(&output_path, &full_data).await?;
    println!("Downloaded {} to {}.", path_display, output_path.display());

    Ok(())
}

fn handle_magnet_parse(uri: String) -> Result<(), BitTorrentError> {
    match ParsedMagnet::parse(&uri) {
        Ok(parsed) => {
            for tracker in &parsed.trackers {
                println!("Tracker URL: {}", tracker);
            }
            println!("Info Hash: {}", parsed.info_hash);
            if let Some(name) = &parsed.name {
                println!("Name: {}", name);
            }
        }
        Err(e) => eprintln!("Error parsing magnet URI: {}", e),
    }
    Ok(())
}

async fn handle_magnet_handshake(uri: String) -> Result<(), BitTorrentError> {
    let parsed_magnet = ParsedMagnet::parse(&uri)?;
    let (mut session, _response, supports_extensions) = parsed_magnet.connect_peer().await?;

    if supports_extensions {
        let ext_result = session.extension_handshake().await?;

        println!("Peer ID: {}", session.peer_id());
        if let Some(ut_metadata_id) = ext_result.ut_metadata_id {
            println!("Peer Metadata Extension ID: {}", ut_metadata_id);
        }
    } else {
        println!("Peer ID: {}", session.peer_id());
    }

    Ok(())
}

async fn handle_magnet_info(uri: String) -> Result<(), BitTorrentError> {
    let parsed_magnet = ParsedMagnet::parse(&uri)?;
    let result = parsed_magnet.fetch_metadata().await?;

    if !result.parsed_magnet.trackers.is_empty() {
        println!("Tracker URL: {}", result.parsed_magnet.trackers[0]);
    }
    println!("Length: {}", result.info.length);
    println!("Info Hash: {}", result.parsed_magnet.info_hash);
    println!("Piece Length: {}", result.info.piece_length);
    println!("Piece Hashes:");
    for piece_hash in &result.info.pieces {
        println!("{}", hex::encode(piece_hash));
    }

    Ok(())
}

async fn handle_magnet_download_piece(
    output: Option<PathBuf>,
    uri: String,
    piece_index: u32,
) -> Result<(), BitTorrentError> {
    let parsed_magnet = ParsedMagnet::parse(&uri)?;
    let MagnetMetadataResult {
        mut session,
        info,
        parsed_magnet: _,
    } = parsed_magnet.fetch_metadata().await?;

    if piece_index as usize >= info.num_pieces() {
        return Err(BitTorrentError::PieceOutOfBounds {
            index: piece_index,
            total: info.num_pieces(),
        });
    }

    let piece_length: u32 = info
        .piece_length(piece_index)
        .try_into()
        .expect("piece_length exceeds u32::MAX");

    // Send Interested and wait for Unchoke
    session.send_message(&PeerMessage::Interested).await?;

    const UNCHOKE_TIMEOUT: Duration = Duration::from_secs(10);
    const MAX_UNCHOKE_ATTEMPTS: usize = 50;

    let mut attempts = 0;
    loop {
        let read_result = timeout(UNCHOKE_TIMEOUT, session.read_message()).await;

        let received = match read_result {
            Ok(Ok(msg)) => msg,
            Ok(Err(e)) => {
                // Connection error or terminal message
                return Err(e);
            }
            Err(_) => {
                // Timeout elapsed
                return Err(BitTorrentError::Timeout(
                    "waiting for Unchoke message".to_string(),
                ));
            }
        };

        match received {
            PeerMessage::Unchoke => break,
            PeerMessage::Choke => {
                return Err(BitTorrentError::PeerChoked);
            }
            _ => {
                attempts += 1;
                if attempts >= MAX_UNCHOKE_ATTEMPTS {
                    return Err(BitTorrentError::Protocol(format!(
                        "exceeded {} attempts waiting for Unchoke",
                        MAX_UNCHOKE_ATTEMPTS
                    )));
                }
                // Continue waiting for other message types (Bitfield, Have, etc.)
            }
        }
    }

    let piece_data = session.download_piece(piece_index, piece_length).await?;

    // Verify piece hash
    let computed_hash = Sha1::digest(&piece_data);
    let expected_hash = &info.pieces[piece_index as usize];
    if computed_hash.as_slice() != expected_hash {
        return Err(BitTorrentError::HashMismatch {
            index: piece_index,
            expected: hex::encode(expected_hash),
            got: hex::encode(computed_hash),
        });
    }

    if let Some(output_path) = output {
        tokio::fs::write(&output_path, &piece_data).await?;
        println!(
            "Piece {} downloaded to {}.",
            piece_index,
            output_path.display()
        );
    } else {
        println!(
            "Downloaded piece {} ({} bytes)",
            piece_index,
            piece_data.len()
        );
    }

    Ok(())
}

async fn handle_magnet_download(
    output: Option<PathBuf>,
    uri: String,
) -> Result<(), BitTorrentError> {
    let parsed_magnet = ParsedMagnet::parse(&uri)?;
    let info_hash = *parsed_magnet.info_hash_ref();

    let MagnetMetadataResult {
        session: _,
        info,
        parsed_magnet,
    } = ParsedMagnet::parse(&uri)?.fetch_metadata().await?;

    let shared = Arc::new(SharedDownloadContext::from_info(&info, info_hash));
    let peers = parsed_magnet.get_peers().await?;

    let full_data = shared.download_all(peers).await?;

    let output_path = output.unwrap_or_else(|| PathBuf::from(&info.name));
    tokio::fs::write(&output_path, &full_data).await?;
    println!("Downloaded {} to {}.", info.name, output_path.display());

    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), BitTorrentError> {
    let cli = Cli::parse();
    match cli.command {
        Command::Decode { input } => handle_decode(input)?,
        Command::Info { path } => handle_info(path)?,
        Command::Peers { path } => handle_peers(path).await?,
        Command::Handshake { path, peer } => handle_handshake(path, peer).await?,
        Command::DownloadPiece {
            output,
            path,
            piece_index,
        } => handle_download_piece(output, path, piece_index).await?,
        Command::Download { output, path } => handle_download(output, path).await?,
        Command::MagnetParse { uri } => handle_magnet_parse(uri)?,
        Command::MagnetHandshake { uri } => handle_magnet_handshake(uri).await?,
        Command::MagnetInfo { uri } => handle_magnet_info(uri).await?,
        Command::MagnetDownloadPiece {
            output,
            uri,
            piece_index,
        } => handle_magnet_download_piece(output, uri, piece_index).await?,
        Command::MagnetDownload { output, uri } => handle_magnet_download(output, uri).await?,
    }
    Ok(())
}
