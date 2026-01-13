//! Magnet link parsing and metadata fetching.

use async_trait::async_trait;
use iref::Uri;
use sha1::{Digest, Sha1};

use crate::bencode::decode_bencode;
use crate::error::BitTorrentError;
use crate::peer::PeerSession;
use crate::tracker::get_peers_from_tracker;
use crate::types::{InfoHash, PeerAddr};

use super::file::TorrentInfo;
use super::source::TorrentSource;

/// A parsed magnet URI.
pub struct ParsedMagnet {
    /// The info hash from the magnet link.
    pub info_hash: InfoHash,
    /// Display name (optional).
    pub name: Option<String>,
    /// Tracker URLs from the magnet link.
    pub trackers: Vec<String>,
}

impl ParsedMagnet {
    /// Parses a magnet URI string.
    pub fn parse(uri: &str) -> Result<Self, BitTorrentError> {
        let parsed = Uri::new(uri).map_err(|e| BitTorrentError::InvalidMagnet(e.to_string()))?;

        if parsed.scheme().as_str() != "magnet" {
            return Err(BitTorrentError::InvalidMagnet(
                "URI scheme is not 'magnet'".to_string(),
            ));
        }

        let mut info_hash_hex = None;
        let mut name = None;
        let mut trackers = Vec::new();

        for (key, value) in parsed
            .query()
            .ok_or(BitTorrentError::InvalidMagnet(
                "No query parameters found".to_string(),
            ))?
            .as_str()
            .split('&')
            .map(|pair| {
                let mut split = pair.splitn(2, '=');
                (split.next().unwrap_or(""), split.next())
            })
        {
            match key {
                "xt" => {
                    if let Some(v) = value
                        && v.starts_with("urn:btih:")
                    {
                        info_hash_hex = Some(v["urn:btih:".len()..].to_string());
                    }
                }
                "dn" => {
                    if let Some(v) = value {
                        name = Some(v.to_string());
                    }
                }
                "tr" => {
                    if let Some(v) = value {
                        let decoded =
                            urlencoding::decode(v).unwrap_or(std::borrow::Cow::Borrowed(v));
                        trackers.push(decoded.into_owned());
                    }
                }
                _ => {}
            }
        }

        let info_hash_hex = info_hash_hex.ok_or(BitTorrentError::InvalidMagnet(
            "Missing 'xt' parameter with info hash".to_string(),
        ))?;
        let info_hash = InfoHash::from_hex(&info_hash_hex)?;

        Ok(ParsedMagnet {
            info_hash,
            name,
            trackers,
        })
    }

    /// Returns a reference to the info hash.
    pub fn info_hash_ref(&self) -> &InfoHash {
        &self.info_hash
    }

    /// Connects to a peer that supports extensions and performs the handshake.
    /// Tries multiple peers until one works.
    /// Returns the session, handshake response, and whether the peer supports extensions.
    pub async fn connect_peer(&self) -> Result<(PeerSession, [u8; 68], bool), BitTorrentError> {
        let peers = self.get_peers().await?;
        if peers.is_empty() {
            return Err(BitTorrentError::NoPeers);
        }

        let mut last_error = None;
        
        // Try multiple peers until we find one that works and supports extensions
        for peer in &peers {
            // For magnet links, we don't know num_pieces until metadata is fetched
            match PeerSession::connect(peer, &self.info_hash, 0).await {
                Ok((session, response)) => {
                    // Check if peer supports extensions (reserved byte 5 has bit 0x10 set)
                    let reserved_bytes = &response[20..28];
                    let supports_extensions = (reserved_bytes[5] & 0x10) != 0;
                    
                    if supports_extensions {
                        return Ok((session, response, true));
                    } else {
                        last_error = Some(BitTorrentError::NoExtensionSupport);
                        continue;
                    }
                }
                Err(e) => {
                    last_error = Some(e);
                    continue;
                }
            }
        }

        Err(last_error.unwrap_or(BitTorrentError::NoPeers))
    }

    /// Fetches torrent metadata from peers using the extension protocol.
    /// Tries multiple peers until one successfully provides the metadata.
    /// Returns the session (ready for further use), parsed TorrentInfo, and self.
    pub async fn fetch_metadata(self) -> Result<MagnetMetadataResult, BitTorrentError> {
        let peers = self.get_peers().await?;
        if peers.is_empty() {
            return Err(BitTorrentError::NoPeers);
        }

        let mut last_error: Option<BitTorrentError> = None;

        for peer in &peers {
            // Try to connect and get metadata from this peer
            match self.try_fetch_metadata_from_peer(peer).await {
                Ok((session, info)) => {
                    return Ok(MagnetMetadataResult {
                        session,
                        info,
                        parsed_magnet: self,
                    });
                }
                Err(e) => {
                    eprintln!("Failed to fetch metadata from {}: {}", peer, e);
                    last_error = Some(e);
                    continue;
                }
            }
        }

        Err(last_error.unwrap_or(BitTorrentError::NoPeers))
    }

    /// Tries to fetch metadata from a specific peer.
    async fn try_fetch_metadata_from_peer(
        &self,
        peer: &PeerAddr,
    ) -> Result<(PeerSession, TorrentInfo), BitTorrentError> {
        let (mut session, response) = PeerSession::connect(peer, &self.info_hash, 0).await?;

        // Check if peer supports extensions
        let reserved_bytes = &response[20..28];
        if (reserved_bytes[5] & 0x10) == 0 {
            return Err(BitTorrentError::NoExtensionSupport);
        }

        // Perform extension handshake
        let ext_result = session.extension_handshake().await?;

        let ut_metadata_id = ext_result
            .ut_metadata_id
            .ok_or(BitTorrentError::NoMetadataSupport)?;

        let metadata_size = ext_result
            .metadata_size
            .ok_or(BitTorrentError::NoMetadataSize)?;

        // Fetch all metadata pieces
        let metadata = session
            .fetch_metadata(ut_metadata_id, metadata_size)
            .await?;

        // Validate hash matches the info hash from the magnet link
        let computed_hash = Sha1::digest(&metadata);
        if computed_hash.as_slice() != self.info_hash.as_bytes() {
            return Err(BitTorrentError::MetadataHashMismatch {
                expected: self.info_hash.to_hex(),
                got: hex::encode(computed_hash),
            });
        }

        // Parse the metadata using TorrentInfo
        let info_dict = decode_bencode(&mut metadata.as_slice())?;
        let info = TorrentInfo::try_from(&info_dict)?;

        Ok((session, info))
    }
}

#[async_trait]
impl TorrentSource for ParsedMagnet {
    fn info_hash(&self) -> &InfoHash {
        &self.info_hash
    }

    fn trackers(&self) -> &[String] {
        &self.trackers
    }

    async fn get_peers(&self) -> Result<Vec<PeerAddr>, BitTorrentError> {
        get_peers_from_tracker(&self.trackers, &self.info_hash, 999).await
    }
}

/// Result of fetching metadata via the extension protocol.
pub struct MagnetMetadataResult {
    /// The peer session, ready for downloading pieces.
    pub session: PeerSession,
    /// The parsed torrent info from the metadata.
    pub info: TorrentInfo,
    /// The original parsed magnet link.
    pub parsed_magnet: ParsedMagnet,
}
