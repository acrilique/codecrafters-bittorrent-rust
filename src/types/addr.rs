//! Peer network address type.

use std::{fmt, net::SocketAddr, str::FromStr};

use crate::BitTorrentError;

/// A peer's network address (IP + port).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PeerAddr(pub SocketAddr);

impl PeerAddr {
    /// Creates a new PeerAddr from a SocketAddr.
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

    /// Creates a PeerAddr from compact 18-byte IPv6 representation (16 bytes IP + 2 bytes port).
    pub fn from_compact_v6(bytes: &[u8]) -> Result<Self, BitTorrentError> {
        if bytes.len() < 18 {
            return Err(BitTorrentError::Protocol(
                "compact IPv6 peer address must be 18 bytes".to_string(),
            ));
        }
        let ip_bytes: [u8; 16] = bytes[0..16].try_into().unwrap();
        let ip = std::net::Ipv6Addr::from(ip_bytes);
        let port = u16::from_be_bytes([bytes[16], bytes[17]]);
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_peer_addr_from_compact() {
        let bytes = [127, 0, 0, 1, 0x1A, 0xE1]; // 127.0.0.1:6881
        let addr = PeerAddr::from_compact(&bytes).unwrap();
        assert_eq!(addr.to_string(), "127.0.0.1:6881");
    }
}
