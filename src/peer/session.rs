//! Peer session management and communication.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::time::Duration;

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};

use crate::bencode::{BencodeValue, decode_bencode, encode_bencode};
use crate::error::BitTorrentError;
use crate::types::{Bitfield, InfoHash, PeerAddr, PeerId};

use super::message::PeerMessage;
use super::state::PeerState;

/// Block size for piece downloads (16 KiB)
pub const BLOCK_SIZE: u32 = 16384;
/// Number of concurrent requests to pipeline (higher = better throughput, but more memory)
pub const PIPELINE_SIZE: usize = 5;
/// Maximum peer message length to prevent malicious allocations (1 MiB)
const MAX_MSG_LEN: usize = 1 << 20;

/// Extension message ID for BEP 10
const EXTENSION_MESSAGE_ID: u8 = 20;
/// Extension handshake ID (always 0)
const EXTENSION_HANDSHAKE_ID: u8 = 0;

// ─── Timeout constants ───────────────────────────────────────────────────────
/// Timeout for establishing a TCP connection to a peer
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// Timeout for the BitTorrent handshake (write and read)
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
/// Timeout for waiting for the initial bitfield message
const BITFIELD_TIMEOUT: Duration = Duration::from_secs(10);
/// Timeout for waiting for the unchoke message after sending interested
const UNCHOKE_TIMEOUT: Duration = Duration::from_secs(10);
/// Timeout for reading a single message from the stream
const MESSAGE_READ_TIMEOUT: Duration = Duration::from_secs(10);
/// Timeout for the entire extension handshake process
const EXTENSION_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
/// Timeout for receiving a metadata piece response
const METADATA_RECEIVE_TIMEOUT: Duration = Duration::from_secs(30);

/// Result of an extension handshake with a peer.
#[derive(Debug)]
pub struct ExtensionHandshakeResult {
    /// The peer's ut_metadata extension ID (if supported)
    pub ut_metadata_id: Option<u8>,
    /// The metadata size reported by the peer (if available)
    pub metadata_size: Option<u64>,
}

/// Builder for creating a `PeerSession` with a fluent API.
#[derive(Clone)]
pub struct PeerSessionBuilder {
    info_hash: Option<InfoHash>,
    num_pieces: usize,
    enable_extensions: bool,
}

impl Default for PeerSessionBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl PeerSessionBuilder {
    /// Creates a new builder with default settings.
    pub fn new() -> Self {
        Self {
            info_hash: None,
            num_pieces: 0,
            enable_extensions: true,
        }
    }

    /// Sets the info hash for the session.
    pub fn info_hash(mut self, hash: InfoHash) -> Self {
        self.info_hash = Some(hash);
        self
    }

    /// Sets the number of pieces (for bitfield initialization).
    /// Use 0 if unknown (e.g., magnet links before metadata).
    pub fn num_pieces(mut self, num: usize) -> Self {
        self.num_pieces = num;
        self
    }

    /// Whether to advertise extension protocol support (BEP 10).
    /// Defaults to true.
    pub fn enable_extensions(mut self, enable: bool) -> Self {
        self.enable_extensions = enable;
        self
    }

    /// Connects to the peer and performs the handshake.
    /// Returns the session and the 68-byte handshake response.
    pub async fn connect(
        self,
        peer_addr: &PeerAddr,
    ) -> Result<(PeerSession, [u8; 68]), BitTorrentError> {
        let info_hash = self
            .info_hash
            .ok_or_else(|| BitTorrentError::Protocol("info_hash is required".to_string()))?;

        let mut stream = timeout(CONNECT_TIMEOUT, TcpStream::connect(peer_addr.socket_addr()))
            .await
            .map_err(|_| BitTorrentError::Timeout("TCP connect".to_string()))??;

        let our_peer_id = PeerId::random();
        let mut message = Vec::with_capacity(68);
        message.push(19);
        message.extend_from_slice(b"BitTorrent protocol");

        // Reserved bytes: byte 5 = 0x10 indicates extension protocol support (BEP 10)
        if self.enable_extensions {
            message.extend_from_slice(&[0, 0, 0, 0, 0, 0x10, 0, 0]);
        } else {
            message.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0, 0]);
        }

        message.extend_from_slice(info_hash.as_bytes());
        message.extend_from_slice(our_peer_id.as_bytes());

        timeout(HANDSHAKE_TIMEOUT, stream.write_all(&message))
            .await
            .map_err(|_| BitTorrentError::Timeout("handshake write".to_string()))??;

        let mut response = [0u8; 68];
        timeout(HANDSHAKE_TIMEOUT, stream.read_exact(&mut response))
            .await
            .map_err(|_| BitTorrentError::Timeout("handshake read".to_string()))??;

        if &response[28..48] != info_hash.as_bytes() {
            return Err(BitTorrentError::Handshake("info_hash mismatch".to_string()));
        }

        let peer_id = PeerId::from_slice(&response[48..68])?;

        let session = PeerSession {
            stream,
            info_hash,
            peer_id,
            state: PeerState::new(self.num_pieces),
        };

        Ok((session, response))
    }
}

/// A peer session wrapping a TCP connection with BitTorrent protocol state.
pub struct PeerSession {
    stream: TcpStream,
    info_hash: InfoHash,
    peer_id: PeerId,
    /// Protocol state (choking, interested, bitfield)
    state: PeerState,
}

impl PeerSession {
    /// Returns a builder for creating a peer session.
    pub fn builder() -> PeerSessionBuilder {
        PeerSessionBuilder::new()
    }

    /// Connects to a peer and performs the handshake.
    /// Returns the session and the full 68-byte handshake response.
    ///
    /// Use `num_pieces = 0` if the number of pieces is unknown (e.g., magnet links
    /// before metadata is fetched). The bitfield will be resized when received.
    pub async fn connect(
        peer_addr: &PeerAddr,
        info_hash: &InfoHash,
        num_pieces: usize,
    ) -> Result<(Self, [u8; 68]), BitTorrentError> {
        Self::builder()
            .info_hash(*info_hash)
            .num_pieces(num_pieces)
            .connect(peer_addr)
            .await
    }

    /// Creates a ready-to-use session: handshake, bitfield, interested, and unchoke.
    pub async fn ready_to_download(
        peer_addr: &PeerAddr,
        info_hash: &InfoHash,
        num_pieces: usize,
    ) -> Result<Self, BitTorrentError> {
        let (mut session, _response) = Self::connect(peer_addr, info_hash, num_pieces).await?;

        // Wait for Bitfield message, skipping keep-alives and other messages
        let bitfield_wait = async {
            loop {
                let received = session.read_message_and_update_state().await?;
                match received {
                    PeerMessage::Bitfield { .. } => break Ok::<_, BitTorrentError>(()),
                    _ => continue,
                }
            }
        };
        timeout(BITFIELD_TIMEOUT, bitfield_wait)
            .await
            .map_err(|_| BitTorrentError::Timeout("waiting for bitfield".to_string()))??;

        // Send Interested message and update our state
        session.send_interested().await?;

        // Wait for Unchoke message
        let unchoke_wait = async {
            loop {
                let received = session.read_message_and_update_state().await?;
                match received {
                    PeerMessage::Unchoke => break Ok::<_, BitTorrentError>(()),
                    PeerMessage::Choke => continue,
                    PeerMessage::Have { .. } => continue,
                    PeerMessage::Bitfield { .. } => continue,
                    _ => continue,
                }
            }
        };
        timeout(UNCHOKE_TIMEOUT, unchoke_wait)
            .await
            .map_err(|_| BitTorrentError::Timeout("waiting for unchoke".to_string()))??;

        Ok(session)
    }

    /// Returns a reference to the current peer state.
    pub fn state(&self) -> &PeerState {
        &self.state
    }

    /// Returns a mutable reference to the peer state.
    pub fn state_mut(&mut self) -> &mut PeerState {
        &mut self.state
    }

    /// Returns true if we can currently request pieces from the peer.
    pub fn can_request(&self) -> bool {
        self.state.can_request()
    }

    /// Returns true if we can currently upload pieces to the peer.
    pub fn can_upload(&self) -> bool {
        self.state.can_upload()
    }

    /// Returns the peer's ID from the handshake.
    pub fn peer_id(&self) -> &PeerId {
        &self.peer_id
    }

    /// Returns the info hash for this session.
    pub fn info_hash(&self) -> &InfoHash {
        &self.info_hash
    }

    /// Returns a mutable reference to the underlying stream.
    pub fn stream_mut(&mut self) -> &mut TcpStream {
        &mut self.stream
    }

    /// Sends a peer message (low-level, does not update state).
    pub async fn send_message(&mut self, msg: &PeerMessage) -> Result<(), BitTorrentError> {
        self.stream.write_all(&msg.to_bytes()).await?;
        Ok(())
    }

    /// Sends an Interested message and updates our state.
    pub async fn send_interested(&mut self) -> Result<(), BitTorrentError> {
        self.send_message(&PeerMessage::Interested).await?;
        self.state.am_interested = true;
        Ok(())
    }

    /// Sends Interested and waits for the peer to Unchoke us.
    ///
    /// This is a common pattern needed before downloading pieces. It handles
    /// various messages that may arrive before the Unchoke (Bitfield, Have, etc.).
    ///
    /// # Arguments
    /// * `timeout_duration` - Per-message read timeout (not total wait time)
    /// * `max_attempts` - Maximum number of non-Unchoke messages to tolerate
    ///
    /// # Returns
    /// `Ok(())` once unchoked, or an error if choked, timed out, or max attempts exceeded.
    pub async fn send_interested_and_wait_for_unchoke(
        &mut self,
        timeout_duration: Duration,
        max_attempts: usize,
    ) -> Result<(), BitTorrentError> {
        self.send_interested().await?;

        let mut attempts = 0;
        loop {
            let read_result = timeout(timeout_duration, self.read_message_and_update_state()).await;

            let received = match read_result {
                Ok(Ok(msg)) => msg,
                Ok(Err(e)) => return Err(e),
                Err(_) => {
                    return Err(BitTorrentError::Timeout(
                        "waiting for Unchoke message".to_string(),
                    ));
                }
            };

            match received {
                PeerMessage::Unchoke => return Ok(()),
                PeerMessage::Choke => return Err(BitTorrentError::PeerChoked),
                _ => {
                    attempts += 1;
                    if attempts >= max_attempts {
                        return Err(BitTorrentError::Protocol(format!(
                            "exceeded {} attempts waiting for Unchoke",
                            max_attempts
                        )));
                    }
                    // Continue waiting for other message types (Bitfield, Have, etc.)
                }
            }
        }
    }

    /// Sends a NotInterested message and updates our state.
    pub async fn send_not_interested(&mut self) -> Result<(), BitTorrentError> {
        self.send_message(&PeerMessage::NotInterested).await?;
        self.state.am_interested = false;
        Ok(())
    }

    /// Sends a Choke message and updates our state.
    pub async fn send_choke(&mut self) -> Result<(), BitTorrentError> {
        self.send_message(&PeerMessage::Choke).await?;
        self.state.am_choking = true;
        Ok(())
    }

    /// Sends an Unchoke message and updates our state.
    pub async fn send_unchoke(&mut self) -> Result<(), BitTorrentError> {
        self.send_message(&PeerMessage::Unchoke).await?;
        self.state.am_choking = false;
        Ok(())
    }

    /// Reads the next peer message, skipping keep-alive messages.
    /// Does NOT update internal state - use `read_message_and_update_state` for that.
    pub async fn read_message(&mut self) -> Result<PeerMessage, BitTorrentError> {
        let mut len_buf = [0u8; 4];
        loop {
            self.stream.read_exact(&mut len_buf).await?;
            let msg_len = u32::from_be_bytes(len_buf) as usize;

            if msg_len == 0 {
                continue; // Skip keep-alive
            }

            if msg_len > MAX_MSG_LEN {
                return Err(BitTorrentError::MessageTooLarge {
                    length: msg_len,
                    max: MAX_MSG_LEN,
                });
            }

            let mut buf = vec![0u8; msg_len];
            self.stream.read_exact(&mut buf).await?;

            return PeerMessage::from_bytes(&buf);
        }
    }

    /// Reads the next peer message and updates internal state accordingly.
    /// This is the preferred method for maintaining accurate protocol state.
    pub async fn read_message_and_update_state(&mut self) -> Result<PeerMessage, BitTorrentError> {
        let msg = self.read_message().await?;
        self.update_state_from_message(&msg);
        Ok(msg)
    }

    /// Updates internal state based on a received message.
    pub fn update_state_from_message(&mut self, msg: &PeerMessage) {
        match msg {
            PeerMessage::Choke => self.state.on_peer_choke(),
            PeerMessage::Unchoke => self.state.on_peer_unchoke(),
            PeerMessage::Interested => self.state.on_peer_interested(),
            PeerMessage::NotInterested => self.state.on_peer_not_interested(),
            PeerMessage::Have { piece_index } => self.state.on_peer_have(*piece_index),
            PeerMessage::Bitfield { bitfield } => {
                // Infer num_pieces from bitfield length if we didn't know it
                let num_pieces = if self.state.bitfield.num_pieces() == 0 {
                    bitfield.len() * 8
                } else {
                    self.state.bitfield.num_pieces()
                };
                self.state
                    .on_peer_bitfield(Bitfield::from_bytes(bitfield.clone(), num_pieces));
            }
            _ => {}
        }
    }

    /// Downloads a piece from the peer.
    pub async fn download_piece(
        &mut self,
        piece_index: u32,
        piece_length: u32,
    ) -> Result<Vec<u8>, BitTorrentError> {
        // Timeout for waiting for unchoke after being choked
        const UNCHOKE_WAIT_TIMEOUT: Duration = Duration::from_secs(10);
        // Timeout for receiving each block (generous to handle slow peers)
        const BLOCK_TIMEOUT: Duration = Duration::from_secs(30);

        // Pre-calculate all blocks needed for this piece
        let mut pending_requests: VecDeque<(u32, u32)> = VecDeque::new();
        let mut offset: u32 = 0;
        while offset < piece_length {
            let req_length = std::cmp::min(BLOCK_SIZE, piece_length - offset);
            pending_requests.push_back((offset, req_length));
            offset += req_length;
        }

        let mut outstanding: HashSet<u32> = HashSet::new();
        let mut received_blocks: HashMap<u32, Vec<u8>> = HashMap::new();

        // Send initial burst of requests (up to PIPELINE_SIZE)
        while outstanding.len() < PIPELINE_SIZE && !pending_requests.is_empty() {
            let (begin, length) = pending_requests.pop_front().unwrap();
            self.send_message(&PeerMessage::Request {
                index: piece_index,
                begin,
                length,
            })
            .await?;
            outstanding.insert(begin);
        }

        // Receive responses and keep pipeline full
        while !outstanding.is_empty() {
            let received = timeout(BLOCK_TIMEOUT, self.read_message())
                .await
                .map_err(|_| BitTorrentError::Timeout("waiting for block".to_string()))??;
            match received {
                PeerMessage::Piece {
                    index,
                    begin,
                    block,
                } => {
                    // Skip blocks for wrong piece index (stale response from previous session)
                    if index != piece_index {
                        continue;
                    }
                    // Skip unexpected blocks (stale response or duplicate)
                    if !outstanding.remove(&begin) {
                        continue;
                    }
                    received_blocks.insert(begin, block);

                    // Immediately send next request to keep pipeline full
                    if let Some((next_begin, next_length)) = pending_requests.pop_front() {
                        self.send_message(&PeerMessage::Request {
                            index: piece_index,
                            begin: next_begin,
                            length: next_length,
                        })
                        .await?;
                        outstanding.insert(next_begin);
                    }
                }
                PeerMessage::Choke => {
                    // Wait for unchoke with timeout instead of immediately failing
                    self.state.on_peer_choke();
                    let unchoke_wait = async {
                        loop {
                            let msg = self.read_message().await?;
                            match msg {
                                PeerMessage::Unchoke => {
                                    self.state.on_peer_unchoke();
                                    return Ok::<_, BitTorrentError>(());
                                }
                                PeerMessage::Piece {
                                    index,
                                    begin,
                                    block,
                                } => {
                                    // Still receiving pieces, process them
                                    if index == piece_index && outstanding.remove(&begin) {
                                        received_blocks.insert(begin, block);
                                    }
                                }
                                _ => continue,
                            }
                        }
                    };
                    match timeout(UNCHOKE_WAIT_TIMEOUT, unchoke_wait).await {
                        Ok(Ok(())) => {}                                   // Successfully received unchoke
                        Ok(Err(e)) => return Err(e),                       // Inner error (IO, etc.)
                        Err(_) => return Err(BitTorrentError::PeerChoked), // Timeout
                    }
                    // Re-send any outstanding requests after unchoke
                    for &offset in &outstanding {
                        let length = std::cmp::min(BLOCK_SIZE, piece_length - offset);
                        self.send_message(&PeerMessage::Request {
                            index: piece_index,
                            begin: offset,
                            length,
                        })
                        .await?;
                    }
                }
                _ => continue,
            }
        }

        // Reassemble piece data in correct order
        let mut piece_data = Vec::with_capacity(piece_length as usize);
        offset = 0;
        while offset < piece_length {
            let block = received_blocks
                .remove(&offset)
                .ok_or(BitTorrentError::MissingBlock { offset })?;
            offset += block.len() as u32;
            piece_data.extend(block);
        }

        Ok(piece_data)
    }

    /// Reads a raw message from the stream (length prefix + payload).
    /// Returns None for keep-alive messages.
    /// Uses MESSAGE_READ_TIMEOUT for each read operation.
    pub async fn read_raw_message(&mut self) -> Result<Option<Vec<u8>>, BitTorrentError> {
        let mut len_buf = [0u8; 4];
        timeout(MESSAGE_READ_TIMEOUT, self.stream.read_exact(&mut len_buf))
            .await
            .map_err(|_| BitTorrentError::Timeout("reading message length".to_string()))??;
        let msg_len = u32::from_be_bytes(len_buf) as usize;

        if msg_len == 0 {
            return Ok(None); // Keep-alive
        }

        if msg_len > MAX_MSG_LEN {
            return Err(BitTorrentError::MessageTooLarge {
                length: msg_len,
                max: MAX_MSG_LEN,
            });
        }

        let mut buf = vec![0u8; msg_len];
        timeout(MESSAGE_READ_TIMEOUT, self.stream.read_exact(&mut buf))
            .await
            .map_err(|_| BitTorrentError::Timeout("reading message payload".to_string()))??;
        Ok(Some(buf))
    }

    /// Sends an extension message.
    pub async fn send_extension_message(
        &mut self,
        ext_msg_id: u8,
        payload: &[u8],
    ) -> Result<(), BitTorrentError> {
        let msg_len = (2 + payload.len()) as u32;
        let mut msg = msg_len.to_be_bytes().to_vec();
        msg.push(EXTENSION_MESSAGE_ID);
        msg.push(ext_msg_id);
        msg.extend(payload);
        self.stream.write_all(&msg).await?;
        Ok(())
    }

    /// Performs the extension handshake (BEP 10).
    /// Returns the peer's extension capabilities.
    /// Uses EXTENSION_HANDSHAKE_TIMEOUT for the entire operation.
    pub async fn extension_handshake(
        &mut self,
    ) -> Result<ExtensionHandshakeResult, BitTorrentError> {
        timeout(EXTENSION_HANDSHAKE_TIMEOUT, self.extension_handshake_inner())
            .await
            .map_err(|_| BitTorrentError::Timeout("extension handshake".to_string()))?
    }

    /// Inner implementation of extension_handshake without timeout wrapper.
    async fn extension_handshake_inner(
        &mut self,
    ) -> Result<ExtensionHandshakeResult, BitTorrentError> {
        // Build extension handshake payload: {"m": {"ut_metadata": 1}}
        let mut m_dict = BTreeMap::new();
        m_dict.insert(b"ut_metadata".to_vec(), BencodeValue::Integer(1));

        let mut ext_handshake = BTreeMap::new();
        ext_handshake.insert(b"m".to_vec(), BencodeValue::Dictionary(m_dict));

        let payload = encode_bencode(&BencodeValue::Dictionary(ext_handshake));

        // Send extension handshake (ext_msg_id = 0)
        self.send_extension_message(EXTENSION_HANDSHAKE_ID, &payload)
            .await?;

        // Read messages until we get the extension handshake response
        loop {
            let Some(msg_buf) = self.read_raw_message().await? else {
                continue; // Skip keep-alive
            };

            // Check if it's an extension message (ID 20) with handshake (ext ID 0)
            if msg_buf.len() >= 2
                && msg_buf[0] == EXTENSION_MESSAGE_ID
                && msg_buf[1] == EXTENSION_HANDSHAKE_ID
            {
                // Parse the bencoded dictionary
                let mut payload_slice: &[u8] = &msg_buf[2..];
                let ext_dict = decode_bencode(&mut payload_slice)?;

                let mut result = ExtensionHandshakeResult {
                    ut_metadata_id: None,
                    metadata_size: None,
                };

                if let BencodeValue::Dictionary(dict) = ext_dict {
                    // Extract the peer's ut_metadata extension ID
                    if let Some(BencodeValue::Dictionary(m_dict)) = dict.get(b"m".as_slice())
                        && let Some(BencodeValue::Integer(ut_metadata_id)) =
                            m_dict.get(b"ut_metadata".as_slice())
                    {
                        result.ut_metadata_id = Some(*ut_metadata_id as u8);
                    }
                    // Extract metadata_size if present
                    if let Some(BencodeValue::Integer(size)) = dict.get(b"metadata_size".as_slice())
                    {
                        result.metadata_size = Some(*size as u64);
                    }
                }

                return Ok(result);
            }
            // Other message types (like bitfield), skip and continue
        }
    }

    /// Sends a metadata request message for a specific piece.
    pub async fn send_metadata_request(
        &mut self,
        peer_metadata_id: u8,
        piece: u32,
    ) -> Result<(), BitTorrentError> {
        // Build the bencoded dictionary: {'msg_type': 0, 'piece': <piece>}
        let mut request_dict = BTreeMap::new();
        request_dict.insert(b"msg_type".to_vec(), BencodeValue::Integer(0)); // 0 = request
        request_dict.insert(b"piece".to_vec(), BencodeValue::Integer(piece as i64));

        let payload = encode_bencode(&BencodeValue::Dictionary(request_dict));

        // Send extension message with peer's metadata extension ID
        self.send_extension_message(peer_metadata_id, &payload)
            .await?;

        Ok(())
    }

    /// Receives a metadata data message and returns the piece index and raw metadata bytes.
    /// The caller should validate the hash and parse the info dictionary.
    /// Uses METADATA_RECEIVE_TIMEOUT for the entire operation.
    pub async fn receive_metadata(&mut self) -> Result<(u32, Vec<u8>), BitTorrentError> {
        timeout(METADATA_RECEIVE_TIMEOUT, self.receive_metadata_inner())
            .await
            .map_err(|_| BitTorrentError::Timeout("receiving metadata".to_string()))?
    }

    /// Inner implementation of receive_metadata without timeout wrapper.
    async fn receive_metadata_inner(&mut self) -> Result<(u32, Vec<u8>), BitTorrentError> {
        // Our metadata extension ID is always 1 (as we sent in the extension handshake)
        const OUR_METADATA_ID: u8 = 1;

        loop {
            let Some(msg_buf) = self.read_raw_message().await? else {
                continue; // Skip keep-alive
            };

            // Check if it's an extension message (ID 20) with our metadata ID
            if msg_buf.len() >= 2
                && msg_buf[0] == EXTENSION_MESSAGE_ID
                && msg_buf[1] == OUR_METADATA_ID
            {
                // Parse the bencoded dictionary header to find where metadata starts
                let payload = &msg_buf[2..];
                let mut payload_slice: &[u8] = payload;
                let header_dict = decode_bencode(&mut payload_slice)?;

                // payload_slice now points to the remaining bytes (metadata content)
                let metadata_start = payload.len() - payload_slice.len();
                let metadata = payload[metadata_start..].to_vec();

                // Validate it's a data message (msg_type = 1) and extract piece index
                if let BencodeValue::Dictionary(dict) = header_dict
                    && let Some(BencodeValue::Integer(msg_type)) = dict.get(b"msg_type".as_slice())
                {
                    if *msg_type == 1 {
                        // msg_type 1 = data message
                        let piece_index = dict
                            .get(b"piece".as_slice())
                            .and_then(|v| match v {
                                BencodeValue::Integer(i) => Some(*i as u32),
                                _ => None,
                            })
                            .ok_or(BitTorrentError::Protocol(
                                "Missing piece index in metadata response".to_string(),
                            ))?;
                        return Ok((piece_index, metadata));
                    } else if *msg_type == 2 {
                        // msg_type 2 = reject
                        return Err(BitTorrentError::MetadataRejected);
                    }
                }
            }
            // Other message types, skip and continue
        }
    }

    /// Fetches all metadata pieces and returns the complete metadata.
    /// Uses the metadata_size from the extension handshake to determine
    /// how many 16KiB pieces to request. Uses pipelining for efficiency.
    pub async fn fetch_metadata(
        &mut self,
        peer_metadata_id: u8,
        metadata_size: u64,
    ) -> Result<Vec<u8>, BitTorrentError> {
        const METADATA_PIECE_SIZE: u64 = 16384; // 16 KiB per BEP 9

        let num_pieces = metadata_size.div_ceil(METADATA_PIECE_SIZE) as u32;

        // For single piece, just do a simple request-response
        if num_pieces == 1 {
            self.send_metadata_request(peer_metadata_id, 0).await?;
            let (_, piece_data) = self.receive_metadata().await?;
            let mut metadata = piece_data;
            metadata.truncate(metadata_size as usize);
            return Ok(metadata);
        }

        // Use pipelining for multiple pieces
        let mut pending_requests: VecDeque<u32> = (0..num_pieces).collect();
        let mut outstanding: HashSet<u32> = HashSet::new();
        let mut received_pieces: HashMap<u32, Vec<u8>> = HashMap::new();

        // Send initial burst of requests (up to PIPELINE_SIZE)
        while outstanding.len() < PIPELINE_SIZE && !pending_requests.is_empty() {
            let piece = pending_requests.pop_front().unwrap();
            self.send_metadata_request(peer_metadata_id, piece).await?;
            outstanding.insert(piece);
        }

        // Receive responses and keep pipeline full
        while !outstanding.is_empty() {
            let (piece_index, piece_data) = self.receive_metadata().await?;

            if !outstanding.remove(&piece_index) {
                return Err(BitTorrentError::Protocol(format!(
                    "Received unexpected metadata piece {}",
                    piece_index
                )));
            }
            received_pieces.insert(piece_index, piece_data);

            // Immediately send next request to keep pipeline full
            if let Some(next_piece) = pending_requests.pop_front() {
                self.send_metadata_request(peer_metadata_id, next_piece)
                    .await?;
                outstanding.insert(next_piece);
            }
        }

        // Reassemble metadata in correct order
        let mut metadata = Vec::with_capacity(metadata_size as usize);
        for piece in 0..num_pieces {
            let piece_data = received_pieces.remove(&piece).ok_or_else(|| {
                BitTorrentError::Protocol(format!("Missing metadata piece {}", piece))
            })?;
            metadata.extend_from_slice(&piece_data);
        }

        // Truncate to exact metadata_size (last piece may have padding)
        metadata.truncate(metadata_size as usize);

        Ok(metadata)
    }
}
