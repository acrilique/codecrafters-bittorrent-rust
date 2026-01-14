//! SHA1 hash types for torrent and peer identification.

use std::fmt;

use crate::BitTorrentError;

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
}
