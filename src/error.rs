use thiserror::Error;

#[derive(Debug, Error)]
pub enum BitTorrentError {
    // Bencode errors
    #[error("not a bencoded value")]
    ParseError,

    #[error("unexpected end of bencoded string")]
    UnexpectedEof,

    // Torrent file errors
    #[error("incorrectly formed torrent file")]
    MalformedTorrent,

    #[error("sha1-encoded info hash must be 20 bytes long")]
    InvalidInfoHash,

    // I/O errors
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    // Network/HTTP errors
    #[error("HTTP request failed: {0}")]
    Http(#[from] reqwest::Error),

    // Tracker errors
    #[error("tracker error: {0}")]
    Tracker(String),

    #[error("no trackers available")]
    NoTrackers,

    #[error("no peers available from tracker")]
    NoPeers,

    // Protocol errors
    #[error("protocol error: {0}")]
    Protocol(String),

    #[error("handshake failed: {0}")]
    Handshake(String),

    #[error("message too large: {length} bytes (max: {max})")]
    MessageTooLarge { length: usize, max: usize },

    #[error("peer choked during download")]
    PeerChoked,

    // Piece/download errors
    #[error("piece {index} hash mismatch: expected {expected}, got {got}")]
    HashMismatch {
        index: u32,
        expected: String,
        got: String,
    },

    #[error("piece index {index} out of bounds (total: {total})")]
    PieceOutOfBounds { index: u32, total: usize },

    #[error("missing block at offset {offset} during reassembly")]
    MissingBlock { offset: u32 },

    #[error("download incomplete: got {got}/{expected} pieces")]
    IncompleteDownload { got: usize, expected: usize },

    // Magnet/extension errors
    #[error("invalid magnet URI: {0}")]
    InvalidMagnet(String),

    #[error("peer does not support extensions")]
    NoExtensionSupport,

    #[error("peer does not support ut_metadata extension")]
    NoMetadataSupport,

    #[error("peer did not provide metadata_size")]
    NoMetadataSize,

    #[error("peer rejected metadata request")]
    MetadataRejected,

    #[error("metadata hash mismatch: expected {expected}, got {got}")]
    MetadataHashMismatch { expected: String, got: String },

    // Timeout errors
    #[error("operation timed out: {0}")]
    Timeout(String),

    // Hex decoding errors
    #[error("hex decode error: {0}")]
    HexDecode(#[from] hex::FromHexError),
}
