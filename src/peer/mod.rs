//! Peer protocol module.
//!
//! This module contains everything related to peer-to-peer communication:
//! - [`PeerMessage`] - The wire protocol message types
//! - [`PeerSession`] - TCP session management with a peer
//! - [`PeerState`] - Protocol state tracking (choking, interested, bitfield)

mod message;
mod session;
mod state;

pub use message::PeerMessage;
pub use session::PeerSession;
