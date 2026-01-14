use crate::{BitTorrentError, bencode::BencodeValue, piece::calculate_piece_length};

/// Represents a single file in a multi-file torrent.
#[derive(Clone, Debug)]
pub struct FileEntry {
    /// The length of this file in bytes.
    pub length: i64,
    /// The path components for this file (e.g., ["dir", "subdir", "file.txt"]).
    pub path: Vec<String>,
}

/// Information from the "info" dictionary of a torrent file.
#[derive(Clone)]
pub struct TorrentInfo {
    /// Total length of the file(s) in bytes.
    pub length: i64,
    /// Suggested name for the file/directory.
    pub name: String,
    /// Nominal length of each piece in bytes.
    pub piece_length: i64,
    /// SHA1 hashes of each piece.
    pub pieces: Vec<[u8; 20]>,
    /// For multi-file torrents, the list of files. Empty for single-file torrents.
    pub files: Vec<FileEntry>,
}

impl TorrentInfo {
    /// Returns true if this is a multi-file torrent.
    pub fn is_multi_file(&self) -> bool {
        !self.files.is_empty()
    }

    /// Returns the number of pieces in the torrent.
    pub fn num_pieces(&self) -> usize {
        self.pieces.len()
    }

    /// Calculates the actual length of a specific piece.
    /// The last piece may be shorter than the nominal piece length.
    pub fn piece_length(&self, piece_index: u32) -> u64 {
        calculate_piece_length(
            piece_index,
            self.num_pieces(),
            self.length as u64,
            self.piece_length as u64,
        )
    }
}

impl TryFrom<&BencodeValue> for TorrentInfo {
    type Error = BitTorrentError;

    fn try_from(value: &BencodeValue) -> Result<Self, Self::Error> {
        if let BencodeValue::Dictionary(dict) = value {
            // Try single-file mode first (has "length" key)
            // If not present, try multi-file mode (has "files" key)
            let (length, files) = match dict.get(b"length".as_slice()) {
                Some(BencodeValue::Integer(i)) => (*i, Vec::new()),
                _ => {
                    // Multi-file mode: parse file list and sum up all file lengths
                    match dict.get(b"files".as_slice()) {
                        Some(BencodeValue::List(file_list)) => {
                            let mut total_length: i64 = 0;
                            let mut files = Vec::new();
                            for file in file_list {
                                if let BencodeValue::Dictionary(file_dict) = file {
                                    let file_len = match file_dict.get(b"length".as_slice()) {
                                        Some(BencodeValue::Integer(len)) => *len,
                                        _ => return Err(BitTorrentError::MalformedTorrent),
                                    };
                                    let path = match file_dict.get(b"path".as_slice()) {
                                        Some(BencodeValue::List(path_list)) => {
                                            let mut path_components = Vec::new();
                                            for component in path_list {
                                                if let BencodeValue::ByteString(bytes) = component {
                                                    path_components.push(
                                                        String::from_utf8_lossy(bytes).to_string(),
                                                    );
                                                } else {
                                                    return Err(BitTorrentError::MalformedTorrent);
                                                }
                                            }
                                            path_components
                                        }
                                        _ => return Err(BitTorrentError::MalformedTorrent),
                                    };
                                    total_length += file_len;
                                    files.push(FileEntry {
                                        length: file_len,
                                        path,
                                    });
                                } else {
                                    return Err(BitTorrentError::MalformedTorrent);
                                }
                            }
                            (total_length, files)
                        }
                        _ => return Err(BitTorrentError::MalformedTorrent),
                    }
                }
            };
            let name = match dict.get(b"name".as_slice()) {
                Some(BencodeValue::ByteString(bytes)) => String::from_utf8_lossy(bytes).to_string(),
                _ => return Err(BitTorrentError::MalformedTorrent),
            };
            let piece_length = match dict.get(b"piece length".as_slice()) {
                Some(BencodeValue::Integer(i)) => *i,
                _ => return Err(BitTorrentError::MalformedTorrent),
            };
            let pieces_raw = match dict.get(b"pieces".as_slice()) {
                Some(BencodeValue::ByteString(bytes)) => bytes,
                _ => return Err(BitTorrentError::MalformedTorrent),
            };

            // Validate pieces length is a multiple of 20
            if pieces_raw.len() % 20 != 0 {
                return Err(BitTorrentError::MalformedTorrent);
            }

            // Convert to array of 20-byte hashes
            let pieces: Vec<[u8; 20]> = pieces_raw
                .chunks_exact(20)
                .map(|chunk| {
                    let mut arr = [0u8; 20];
                    arr.copy_from_slice(chunk);
                    arr
                })
                .collect();

            Ok(TorrentInfo {
                length,
                name,
                piece_length,
                pieces,
                files,
            })
        } else {
            Err(BitTorrentError::MalformedTorrent)
        }
    }
}
