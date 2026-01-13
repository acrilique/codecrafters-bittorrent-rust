//! Peer protocol state tracking.

use crate::types::Bitfield;

/// Tracks the protocol state between us and a peer.
///
/// BitTorrent has four state variables per connection:
/// - `am_choking`: We are choking the peer (not sending them pieces)
/// - `am_interested`: We are interested in pieces the peer has
/// - `peer_choking`: The peer is choking us (not sending us pieces)
/// - `peer_interested`: The peer is interested in pieces we have
#[derive(Clone, Debug)]
pub struct PeerState {
    /// We are choking the peer (refusing to upload)
    pub am_choking: bool,
    /// We are interested in downloading from the peer
    pub am_interested: bool,
    /// The peer is choking us (refusing to upload)
    pub peer_choking: bool,
    /// The peer is interested in downloading from us
    pub peer_interested: bool,
    /// Pieces the peer has available
    pub bitfield: Bitfield,
}

impl PeerState {
    /// Creates a new peer state with default values.
    /// By default, both sides start choked and not interested.
    pub fn new(num_pieces: usize) -> Self {
        Self {
            am_choking: true,
            am_interested: false,
            peer_choking: true,
            peer_interested: false,
            bitfield: Bitfield::new(num_pieces),
        }
    }

    /// Returns true if we can request pieces from the peer.
    /// This requires us to be interested and the peer to not be choking us.
    pub fn can_request(&self) -> bool {
        self.am_interested && !self.peer_choking
    }

    /// Returns true if we can upload pieces to the peer.
    /// This requires the peer to be interested and us to not be choking them.
    pub fn can_upload(&self) -> bool {
        self.peer_interested && !self.am_choking
    }

    /// Updates state when we receive a Choke message from the peer.
    pub fn on_peer_choke(&mut self) {
        self.peer_choking = true;
    }

    /// Updates state when we receive an Unchoke message from the peer.
    pub fn on_peer_unchoke(&mut self) {
        self.peer_choking = false;
    }

    /// Updates state when we receive an Interested message from the peer.
    pub fn on_peer_interested(&mut self) {
        self.peer_interested = true;
    }

    /// Updates state when we receive a NotInterested message from the peer.
    pub fn on_peer_not_interested(&mut self) {
        self.peer_interested = false;
    }

    /// Updates state when we receive a Have message from the peer.
    pub fn on_peer_have(&mut self, piece_index: u32) {
        self.bitfield.set_piece(piece_index);
    }

    /// Updates state when we receive a Bitfield message from the peer.
    pub fn on_peer_bitfield(&mut self, bitfield: Bitfield) {
        self.bitfield = bitfield;
    }
}
