//! Torrent file parsing and handling.

use async_trait::async_trait;
use sha1::{Digest, Sha1};
use std::{fs, path::PathBuf};

use crate::{
    BitTorrentError,
    bencode::{BencodeValue, decode_bencode, encode_bencode},
    tracker::get_peers_from_tracker,
    types::{InfoHash, PeerAddr},
};

use super::{info::TorrentInfo, source::TorrentSource};

/// A parsed .torrent file.
pub struct ParsedTorrent {
    /// Primary tracker URL (from "announce" field).
    pub tracker_url: String,
    /// All tracker URLs (from "announce-list" or just the primary).
    pub tracker_urls: Vec<String>,
    /// The parsed info dictionary.
    pub info: TorrentInfo,
    /// The raw bencoded info dictionary (for hashing).
    pub info_dict: BencodeValue,
}

impl ParsedTorrent {
    /// Parses a .torrent file from disk.
    pub fn from_file(path: PathBuf) -> Result<Self, BitTorrentError> {
        let encoded = fs::read(path)?;
        let decoded = decode_bencode(&mut encoded.as_slice())?;

        if let BencodeValue::Dictionary(ref dict) = decoded {
            let tracker_url = match dict.get("announce".as_bytes()) {
                Some(BencodeValue::ByteString(bytes)) => String::from_utf8_lossy(bytes).to_string(),
                _ => return Err(BitTorrentError::MalformedTorrent),
            };

            // Parse announce-list if present (list of lists of tracker URLs)
            let mut tracker_urls = Vec::new();
            if let Some(BencodeValue::List(tiers)) = dict.get(b"announce-list".as_slice()) {
                for tier in tiers {
                    if let BencodeValue::List(urls) = tier {
                        for url in urls {
                            if let BencodeValue::ByteString(bytes) = url {
                                tracker_urls.push(String::from_utf8_lossy(bytes).to_string());
                            }
                        }
                    }
                }
            }
            // If no announce-list, use the main announce URL
            if tracker_urls.is_empty() {
                tracker_urls.push(tracker_url.clone());
            }

            let info_value = dict
                .get("info".as_bytes())
                .ok_or(BitTorrentError::MalformedTorrent)?;

            let info_struct = TorrentInfo::try_from(info_value)?;

            return Ok(ParsedTorrent {
                tracker_url,
                tracker_urls,
                info: info_struct,
                info_dict: info_value.clone(),
            });
        }

        Err(BitTorrentError::MalformedTorrent)
    }

    /// Computes the SHA1 hash of the bencoded info dictionary.
    pub fn compute_info_hash(&self) -> InfoHash {
        let hash: [u8; 20] = Sha1::digest(encode_bencode(&self.info_dict)).into();
        InfoHash::new(hash)
    }

    /// Returns the number of pieces in this torrent.
    pub fn num_pieces(&self) -> usize {
        self.info.num_pieces()
    }
}

#[async_trait]
impl TorrentSource for ParsedTorrent {
    fn info_hash(&self) -> &InfoHash {
        unimplemented!()
    }

    fn trackers(&self) -> &[String] {
        &self.tracker_urls
    }

    async fn get_peers(&self) -> Result<Vec<PeerAddr>, BitTorrentError> {
        let info_hash = self.compute_info_hash();
        get_peers_from_tracker(&self.tracker_urls, &info_hash, self.info.length as u64).await
    }
}
