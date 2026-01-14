//! Torrent module.
//!
//! This module contains everything related to torrent metadata:
//! - [`ParsedTorrent`] - Parsing .torrent files
//! - [`ParsedMagnet`] - Parsing magnet URIs
//! - [`TorrentSource`] - Trait unifying both torrent sources
//! - [`TorrentInfo`] - Parsed info dictionary

mod file;
mod magnet;
mod source;

pub use file::{ParsedTorrent, TorrentInfo, calculate_piece_length, verify_piece_hash};
pub use magnet::{MagnetMetadataResult, ParsedMagnet};
pub use source::TorrentSource;
