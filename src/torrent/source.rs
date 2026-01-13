//! Torrent source trait for unifying torrent files and magnet links.

use async_trait::async_trait;

use crate::error::BitTorrentError;
use crate::types::{InfoHash, PeerAddr};

/// A trait for types that can provide torrent information and peers.
///
/// This trait unifies [`ParsedTorrent`](super::ParsedTorrent) and
/// [`ParsedMagnet`](super::ParsedMagnet) so they can be used interchangeably.
///
/// # Example
///
/// ```ignore
/// async fn download_from_source<T: TorrentSource>(source: &T) -> Result<(), BitTorrentError> {
///     println!("Info hash: {}", source.info_hash());
///     let peers = source.get_peers().await?;
///     // ... download logic
///     Ok(())
/// }
/// ```
#[async_trait]
pub trait TorrentSource: Send + Sync {
    /// Returns the 20-byte SHA1 info hash identifying this torrent.
    fn info_hash(&self) -> &InfoHash;

    /// Returns the list of tracker URLs.
    fn trackers(&self) -> &[String];

    /// Returns the primary tracker URL, if any.
    fn primary_tracker(&self) -> Option<&str> {
        self.trackers().first().map(|s| s.as_str())
    }

    /// Queries trackers to get a list of peers for this torrent.
    async fn get_peers(&self) -> Result<Vec<PeerAddr>, BitTorrentError>;
}
