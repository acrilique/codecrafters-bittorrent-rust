//! Torrent module.
//!
//! This module contains everything related to torrent metadata:
//! - [`ParsedTorrent`] - Parsing .torrent files
//! - [`ParsedMagnet`] - Parsing magnet URIs
//! - [`TorrentSource`] - Trait unifying both torrent sources
//! - [`TorrentInfo`] - Parsed info dictionary

mod file;
mod info;
mod magnet;
mod source;
mod writer;

pub use file::ParsedTorrent;
pub use info::TorrentInfo;
pub use magnet::{MagnetMetadataResult, ParsedMagnet};
pub use source::TorrentSource;
pub use writer::StreamingFileWriter;
