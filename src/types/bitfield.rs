//! Bitfield for tracking piece availability.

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

#[cfg(test)]
mod tests {
    use super::*;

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
