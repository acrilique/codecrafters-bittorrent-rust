use std::fmt;
use std::net::SocketAddr;
use std::str::FromStr;

use crate::error::BitTorrentError;

/// A 20-byte SHA1 info hash identifying a torrent.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct InfoHash(pub [u8; 20]);

impl InfoHash {
    /// Creates an InfoHash from a 20-byte array.
    pub const fn new(bytes: [u8; 20]) -> Self {
        Self(bytes)
    }

    /// Creates an InfoHash from a slice, returning an error if not exactly 20 bytes.
    pub fn from_slice(slice: &[u8]) -> Result<Self, BitTorrentError> {
        let arr: [u8; 20] = slice
            .try_into()
            .map_err(|_| BitTorrentError::InvalidInfoHash)?;
        Ok(Self(arr))
    }

    /// Returns the raw bytes of the info hash.
    pub fn as_bytes(&self) -> &[u8; 20] {
        &self.0
    }

    /// Returns the info hash as a hex-encoded string.
    pub fn to_hex(self) -> String {
        hex::encode(self.0)
    }

    /// Parses a hex string into an InfoHash.
    pub fn from_hex(hex_str: &str) -> Result<Self, BitTorrentError> {
        let bytes = hex::decode(hex_str)?;
        Self::from_slice(&bytes)
    }
}

impl AsRef<[u8]> for InfoHash {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

impl AsRef<[u8; 20]> for InfoHash {
    fn as_ref(&self) -> &[u8; 20] {
        &self.0
    }
}

impl From<[u8; 20]> for InfoHash {
    fn from(bytes: [u8; 20]) -> Self {
        Self(bytes)
    }
}

impl fmt::Debug for InfoHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "InfoHash({})", self.to_hex())
    }
}

impl fmt::Display for InfoHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.to_hex())
    }
}

/// A 20-byte peer identifier.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct PeerId(pub [u8; 20]);

impl PeerId {
    /// Creates a PeerId from a 20-byte array.
    #[allow(dead_code)]
    pub const fn new(bytes: [u8; 20]) -> Self {
        Self(bytes)
    }

    /// Creates a PeerId from a slice, returning an error if not exactly 20 bytes.
    pub fn from_slice(slice: &[u8]) -> Result<Self, BitTorrentError> {
        let arr: [u8; 20] = slice
            .try_into()
            .map_err(|_| BitTorrentError::Protocol("peer ID must be 20 bytes".to_string()))?;
        Ok(Self(arr))
    }

    /// Generates a random peer ID.
    pub fn random() -> Self {
        Self(rand::random())
    }

    /// Returns the raw bytes of the peer ID.
    pub fn as_bytes(&self) -> &[u8; 20] {
        &self.0
    }

    /// Returns the peer ID as a hex-encoded string.
    pub fn to_hex(self) -> String {
        hex::encode(self.0)
    }
}

impl AsRef<[u8]> for PeerId {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

impl AsRef<[u8; 20]> for PeerId {
    fn as_ref(&self) -> &[u8; 20] {
        &self.0
    }
}

impl From<[u8; 20]> for PeerId {
    fn from(bytes: [u8; 20]) -> Self {
        Self(bytes)
    }
}

impl fmt::Debug for PeerId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PeerId({})", self.to_hex())
    }
}

impl fmt::Display for PeerId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.to_hex())
    }
}

/// A peer's network address (IP + port).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PeerAddr(pub SocketAddr);

impl PeerAddr {
    /// Creates a new PeerAddr from a SocketAddr.
    #[allow(dead_code)]
    pub const fn new(addr: SocketAddr) -> Self {
        Self(addr)
    }

    /// Returns the underlying SocketAddr.
    pub fn socket_addr(&self) -> SocketAddr {
        self.0
    }

    /// Creates a PeerAddr from compact 6-byte representation (4 bytes IP + 2 bytes port).
    pub fn from_compact(bytes: &[u8]) -> Result<Self, BitTorrentError> {
        if bytes.len() < 6 {
            return Err(BitTorrentError::Protocol(
                "compact peer address must be 6 bytes".to_string(),
            ));
        }
        let ip = std::net::Ipv4Addr::new(bytes[0], bytes[1], bytes[2], bytes[3]);
        let port = u16::from_be_bytes([bytes[4], bytes[5]]);
        Ok(Self(SocketAddr::from((ip, port))))
    }
}

impl fmt::Display for PeerAddr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl FromStr for PeerAddr {
    type Err = BitTorrentError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let addr = SocketAddr::from_str(s)
            .map_err(|e| BitTorrentError::Protocol(format!("invalid peer address: {}", e)))?;
        Ok(Self(addr))
    }
}

impl From<SocketAddr> for PeerAddr {
    fn from(addr: SocketAddr) -> Self {
        Self(addr)
    }
}

/// A bitfield representing which pieces a peer has.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Bitfield {
    data: Vec<u8>,
    num_pieces: usize,
}

impl Bitfield {
    /// Creates a new empty bitfield for the given number of pieces.
    pub fn new(num_pieces: usize) -> Self {
        let num_bytes = num_pieces.div_ceil(8);
        Self {
            data: vec![0; num_bytes],
            num_pieces,
        }
    }

    /// Creates a bitfield from raw bytes.
    /// The `num_pieces` parameter specifies how many pieces are valid;
    /// any trailing bits in the last byte are ignored.
    pub fn from_bytes(data: Vec<u8>, num_pieces: usize) -> Self {
        Self { data, num_pieces }
    }

    /// Returns the raw bytes of the bitfield.
    pub fn as_bytes(&self) -> &[u8] {
        &self.data
    }

    /// Consumes the bitfield and returns the raw bytes.
    pub fn into_bytes(self) -> Vec<u8> {
        self.data
    }

    /// Returns the number of pieces this bitfield tracks.
    pub fn num_pieces(&self) -> usize {
        self.num_pieces
    }

    /// Checks if a piece is available.
    pub fn has_piece(&self, index: u32) -> bool {
        let idx = index as usize;
        if idx >= self.num_pieces {
            return false;
        }
        let byte_index = idx / 8;
        let bit_index = 7 - (idx % 8); // MSB first
        if byte_index >= self.data.len() {
            return false;
        }
        (self.data[byte_index] & (1 << bit_index)) != 0
    }

    /// Marks a piece as available.
    pub fn set_piece(&mut self, index: u32) {
        let idx = index as usize;
        if idx >= self.num_pieces {
            return;
        }
        let byte_index = idx / 8;
        let bit_index = 7 - (idx % 8); // MSB first
        if byte_index < self.data.len() {
            self.data[byte_index] |= 1 << bit_index;
        }
    }

    /// Clears a piece (marks as unavailable).
    pub fn clear_piece(&mut self, index: u32) {
        let idx = index as usize;
        if idx >= self.num_pieces {
            return;
        }
        let byte_index = idx / 8;
        let bit_index = 7 - (idx % 8); // MSB first
        if byte_index < self.data.len() {
            self.data[byte_index] &= !(1 << bit_index);
        }
    }

    /// Returns the count of pieces marked as available.
    pub fn count_available(&self) -> usize {
        let mut count = 0;
        for i in 0..self.num_pieces {
            if self.has_piece(i as u32) {
                count += 1;
            }
        }
        count
    }

    /// Returns an iterator over the indices of available pieces.
    pub fn available_pieces(&self) -> impl Iterator<Item = u32> + '_ {
        (0..self.num_pieces as u32).filter(|&i| self.has_piece(i))
    }

    /// Returns an iterator over the indices of missing pieces.
    pub fn missing_pieces(&self) -> impl Iterator<Item = u32> + '_ {
        (0..self.num_pieces as u32).filter(|&i| !self.has_piece(i))
    }

    /// Checks if all pieces are available.
    pub fn is_complete(&self) -> bool {
        self.count_available() == self.num_pieces
    }

    /// Checks if no pieces are available.
    pub fn is_empty(&self) -> bool {
        self.count_available() == 0
    }
}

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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_info_hash_hex_roundtrip() {
        let bytes = [1u8; 20];
        let hash = InfoHash::new(bytes);
        let hex = hash.to_hex();
        let parsed = InfoHash::from_hex(&hex).unwrap();
        assert_eq!(hash, parsed);
    }

    #[test]
    fn test_peer_addr_from_compact() {
        let bytes = [127, 0, 0, 1, 0x1A, 0xE1]; // 127.0.0.1:6881
        let addr = PeerAddr::from_compact(&bytes).unwrap();
        assert_eq!(addr.to_string(), "127.0.0.1:6881");
    }

    #[test]
    fn test_bitfield_basic() {
        let mut bf = Bitfield::new(10);
        assert!(!bf.has_piece(0));
        assert!(!bf.has_piece(9));
        assert!(bf.is_empty());

        bf.set_piece(0);
        bf.set_piece(5);
        bf.set_piece(9);

        assert!(bf.has_piece(0));
        assert!(bf.has_piece(5));
        assert!(bf.has_piece(9));
        assert!(!bf.has_piece(1));
        assert_eq!(bf.count_available(), 3);

        bf.clear_piece(5);
        assert!(!bf.has_piece(5));
        assert_eq!(bf.count_available(), 2);
    }

    #[test]
    fn test_bitfield_from_bytes() {
        // Binary: 10110000 = 0xB0, meaning pieces 0, 2, 3 are available
        let bf = Bitfield::from_bytes(vec![0xB0], 8);
        assert!(bf.has_piece(0));
        assert!(!bf.has_piece(1));
        assert!(bf.has_piece(2));
        assert!(bf.has_piece(3));
        assert!(!bf.has_piece(4));
    }

    #[test]
    fn test_bitfield_available_pieces() {
        let bf = Bitfield::from_bytes(vec![0b10100000], 8);
        let available: Vec<u32> = bf.available_pieces().collect();
        assert_eq!(available, vec![0, 2]);
    }
}
