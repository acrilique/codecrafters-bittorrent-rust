//! Piece-related utilities.
//!
//! This module contains functions for piece verification and size calculations.

use sha1::{Digest, Sha1};

use crate::BitTorrentError;

/// Verifies that a downloaded piece matches its expected SHA1 hash.
///
/// # Arguments
/// * `piece_data` - The raw bytes of the downloaded piece
/// * `expected_hash` - The expected 20-byte SHA1 hash
/// * `piece_index` - The piece index (used for error messages)
///
/// # Returns
/// `Ok(())` if the hash matches, `Err(BitTorrentError::HashMismatch)` otherwise.
pub fn verify_piece_hash(
    piece_data: &[u8],
    expected_hash: &[u8; 20],
    piece_index: u32,
) -> Result<(), BitTorrentError> {
    let computed_hash = Sha1::digest(piece_data);
    if computed_hash.as_slice() == expected_hash {
        Ok(())
    } else {
        Err(BitTorrentError::HashMismatch {
            index: piece_index,
            expected: hex::encode(expected_hash),
            got: hex::encode(computed_hash),
        })
    }
}

/// Calculate the length of a specific piece.
///
/// The last piece may be shorter than the nominal piece length if
/// the total file length is not evenly divisible.
pub fn calculate_piece_length(
    piece_index: u32,
    num_pieces: usize,
    total_length: u64,
    nominal_piece_length: u64,
) -> u64 {
    if piece_index == num_pieces as u32 - 1 {
        let remaining = total_length % nominal_piece_length;
        if remaining == 0 {
            nominal_piece_length
        } else {
            remaining
        }
    } else {
        nominal_piece_length
    }
}
