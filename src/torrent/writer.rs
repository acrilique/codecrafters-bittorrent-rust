use std::{io::SeekFrom, path::PathBuf};
use tokio::{
    fs::File,
    io::{AsyncSeekExt, AsyncWriteExt},
};

use super::TorrentInfo;
use crate::BitTorrentError;

/// A streaming file writer that writes pieces to disk as they are downloaded.
///
/// This avoids keeping the entire file in memory, which is critical for large files.
/// Writes pieces directly to their final file destinations.
pub struct StreamingFileWriter {
    /// Mapping of file regions to file paths.
    files: Vec<FileMapping>,
    /// Total length of the torrent.
    total_length: u64,
    /// Nominal piece length.
    piece_length: u64,
    /// The base output path.
    output_path: PathBuf,
}

impl StreamingFileWriter {
    /// Creates a new streaming file writer.
    ///
    /// Pre-allocates the output file(s) to the correct size.
    pub async fn new(
        info: TorrentInfo,
        output_path: Option<PathBuf>,
    ) -> Result<Self, BitTorrentError> {
        let base_path = output_path.unwrap_or_else(|| PathBuf::from(&info.name));

        let mut files = Vec::new();

        if info.is_multi_file() {
            // Create base directory
            tokio::fs::create_dir_all(&base_path).await?;

            let mut current_offset = 0;

            for file_entry in &info.files {
                // Build full path
                let mut file_path = base_path.clone();
                for component in &file_entry.path {
                    file_path.push(component);
                }

                // Create parent directories
                if let Some(parent) = file_path.parent() {
                    tokio::fs::create_dir_all(parent).await?;
                }

                // Create and pre-allocate file
                let file = File::options()
                    .write(true)
                    .create(true)
                    .truncate(true)
                    .open(&file_path)
                    .await?;

                file.set_len(file_entry.length as u64).await?;

                // Add mapping
                files.push(FileMapping {
                    path: file_path,
                    start_offset: current_offset,
                    length: file_entry.length as u64,
                });

                current_offset += file_entry.length as u64;
            }
        } else {
            // Single file
            if let Some(parent) = base_path.parent()
                && !parent.as_os_str().is_empty()
            {
                tokio::fs::create_dir_all(parent).await?;
            }

            let file = File::options()
                .write(true)
                .create(true)
                .truncate(true)
                .open(&base_path)
                .await?;

            file.set_len(info.length as u64).await?;

            files.push(FileMapping {
                path: base_path.clone(),
                start_offset: 0,
                length: info.length as u64,
            });
        }

        Ok(Self {
            files,
            total_length: info.length as u64,
            piece_length: info.piece_length as u64,
            output_path: base_path,
        })
    }

    /// Writes a piece to its correct position in the file(s).
    ///
    /// This method is thread-safe and can be called concurrently.
    pub async fn write_piece(
        &self,
        piece_index: u32,
        piece_data: &[u8],
    ) -> Result<(), BitTorrentError> {
        let piece_start = piece_index as u64 * self.piece_length;
        let piece_len = piece_data.len() as u64;
        let piece_end = piece_start + piece_len;

        // Validate the write won't exceed total torrent bounds
        if piece_end > self.total_length {
            return Err(BitTorrentError::Protocol(format!(
                "Piece {} write would exceed bounds: offset={}, len={}, total={}",
                piece_index, piece_start, piece_len, self.total_length
            )));
        }

        // Find relevant files
        // Optimization: We could use binary search, but iterating is fine for reasonable file counts.
        // We look for files that overlap with [piece_start, piece_end)
        for mapping in &self.files {
            let file_start = mapping.start_offset;
            let file_end = file_start + mapping.length;

            // Check intersection
            if file_start < piece_end && file_end > piece_start {
                // Determine the range of bytes to write to this file
                let write_start_global = std::cmp::max(piece_start, file_start);
                let write_end_global = std::cmp::min(piece_end, file_end);

                let write_len = write_end_global - write_start_global;

                // Calculate offsets
                let file_offset = write_start_global - file_start;
                let data_offset = (write_start_global - piece_start) as usize;

                // Get slice of piece data
                let data_slice = &piece_data[data_offset..data_offset + write_len as usize];

                // Open file and write
                let mut file = File::options().write(true).open(&mapping.path).await?;

                file.seek(SeekFrom::Start(file_offset)).await?;
                file.write_all(data_slice).await?;
            }
        }

        Ok(())
    }

    /// Returns the output path.
    pub fn output_path(&self) -> &PathBuf {
        &self.output_path
    }

    /// Finalizes the download.
    pub async fn finalize(self) -> Result<PathBuf, BitTorrentError> {
        // Sync logic to ensure everything is flushed to disk
        for mapping in &self.files {
            let file = File::options().write(true).open(&mapping.path).await?;
            file.sync_all().await?;
        }

        Ok(self.output_path)
    }
}

#[derive(Debug, Clone)]
struct FileMapping {
    path: PathBuf,
    start_offset: u64,
    length: u64,
}
