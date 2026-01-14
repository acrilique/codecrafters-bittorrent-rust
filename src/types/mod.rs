//! Core types for BitTorrent protocol.
//!
//! This module provides the fundamental types used throughout the crate:
//! - [`InfoHash`] and [`PeerId`] - 20-byte SHA1 identifiers
//! - [`PeerAddr`] - Network address for peers
//! - [`Bitfield`] - Piece availability tracking

mod addr;
mod bitfield;
mod hash;

pub use addr::PeerAddr;
pub use bitfield::Bitfield;
pub use hash::{InfoHash, PeerId};
