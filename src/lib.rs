//! A BitTorrent client library.
//!
//! This crate provides types and utilities for implementing a BitTorrent client:
//!
//! - **Torrent parsing**: [`torrent::ParsedTorrent`] for .torrent files,
//!   [`torrent::ParsedMagnet`] for magnet links
//! - **Peer communication**: [`peer::PeerSession`] for managing connections,
//!   [`peer::PeerMessage`] for wire protocol messages
//! - **Tracker communication**: [`tracker::get_peers_from_tracker`] for discovering peers
//! - **Download coordination**: [`download::SharedDownloadContext`] for multi-peer downloads
//!
//! # Example
//!
//! ```ignore
//! use bittorrent::{torrent::ParsedTorrent, peer::PeerSession};
//!
//! let torrent = ParsedTorrent::from_file("example.torrent".into())?;
//! let peers = torrent.get_peers().await?;
//!
//! // Using the builder pattern
//! let (session, _) = PeerSession::builder()
//!     .info_hash(torrent.compute_info_hash())
//!     .num_pieces(torrent.num_pieces())
//!     .connect(&peers[0])
//!     .await?;
//! ```

pub mod bencode;
pub mod download;
pub mod error;
pub mod peer;
pub mod piece;
pub mod torrent;
pub mod tracker;
pub mod types;

// Re-export commonly used items at the crate root
pub use error::BitTorrentError;
pub use piece::{calculate_piece_length, verify_piece_hash};
pub use types::{Bitfield, InfoHash, PeerAddr, PeerId};
