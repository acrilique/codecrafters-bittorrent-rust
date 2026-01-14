//! Download coordination and multi-peer management.
//!
//! Implements piece selection strategies from the BitTorrent economics paper:
//! - **Rarest First**: Prioritize pieces that fewest peers have
//! - **Availability Check**: Only assign pieces to workers that have them

use std::{collections::HashMap, path::PathBuf, sync::Arc, time::Duration};

use tokio::sync::{Mutex, mpsc};

use crate::error::BitTorrentError;
use crate::peer::PeerSession;
use crate::torrent::{ParsedTorrent, TorrentInfo, calculate_piece_length, verify_piece_hash};
use crate::types::{Bitfield, InfoHash, PeerAddr};

/// Shared context for all peer workers (immutable data).
pub struct SharedDownloadContext {
    /// The info hash of the torrent.
    pub info_hash: InfoHash,
    /// SHA1 hashes for each piece.
    pub pieces_hashes: Arc<Vec<[u8; 20]>>,
    /// Number of pieces in the torrent.
    pub num_pieces: usize,
    /// Total length of the torrent in bytes.
    pub total_length: u64,
    /// Nominal piece length (last piece may be shorter).
    pub nominal_piece_length: u64,
    /// Completed pieces stored by index.
    pub completed_pieces: Arc<Mutex<HashMap<u32, Vec<u8>>>>,
}

impl SharedDownloadContext {
    /// Creates a context from a torrent file path.
    #[allow(dead_code)]
    pub fn from_torrent(torrent: PathBuf) -> Result<Self, BitTorrentError> {
        Self::from_parsed_torrent(&ParsedTorrent::from_file(torrent)?)
    }

    /// Creates a context from a parsed torrent.
    pub fn from_parsed_torrent(parsed: &ParsedTorrent) -> Result<Self, BitTorrentError> {
        Ok(Self {
            info_hash: parsed.compute_info_hash(),
            pieces_hashes: Arc::new(parsed.info.pieces.clone()),
            num_pieces: parsed.num_pieces(),
            total_length: parsed.info.length as u64,
            nominal_piece_length: parsed.info.piece_length as u64,
            completed_pieces: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    /// Creates a context from torrent info and info hash.
    pub fn from_info(info: &TorrentInfo, info_hash: InfoHash) -> Self {
        Self {
            info_hash,
            pieces_hashes: Arc::new(info.pieces.clone()),
            num_pieces: info.num_pieces(),
            total_length: info.length as u64,
            nominal_piece_length: info.piece_length as u64,
            completed_pieces: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Downloads all pieces using the provided peers.
    /// Returns the assembled file data.
    ///
    /// Uses "rarest first" piece selection and only assigns pieces to workers
    /// that have them according to their reported bitfield.
    pub async fn download_all(
        self: Arc<Self>,
        peers: Vec<PeerAddr>,
    ) -> Result<Vec<u8>, BitTorrentError> {
        let num_pieces = self.num_pieces;

        // Channels for coordination
        let (retry_tx, mut retry_rx) = mpsc::channel::<u32>(num_pieces);
        let (done_tx, mut done_rx) = mpsc::channel::<u32>(num_pieces); // Now sends piece_index
        let (bitfield_tx, mut bitfield_rx) = mpsc::channel::<(usize, Bitfield)>(peers.len());

        let (worker_txs, handles) = Self::spawn_peer_workers(
            peers,
            Arc::clone(&self),
            retry_tx.clone(),
            done_tx.clone(),
            bitfield_tx,
        );

        // Drop the original senders so channels close when all workers are done
        drop(retry_tx);
        drop(done_tx);

        // Distribute work to peers using rarest-first strategy
        let total_length = self.total_length;
        let num_workers = worker_txs.len();

        let distributor_handle = tokio::spawn(async move {
            if num_workers == 0 {
                return Err("No workers available to distribute pieces".to_string());
            }

            // Track which pieces each worker has (worker_id -> bitfield)
            let mut worker_bitfields: HashMap<usize, Bitfield> = HashMap::new();

            // Track piece rarity (piece_index -> count of workers that have it)
            let mut piece_availability: Vec<usize> = vec![0; num_pieces];

            // All pieces we need to download, will be sorted by rarity
            let mut pending_pieces: Vec<u32> = (0..num_pieces as u32).collect();

            // Pieces currently assigned to workers (to avoid double-assignment)
            let mut in_flight: std::collections::HashSet<u32> = std::collections::HashSet::new();

            // Track completion
            let mut completed_count = 0;
            let mut consecutive_failures = 0;
            const MAX_CONSECUTIVE_FAILURES: usize = 500;

            // Progress tracking
            let download_start = std::time::Instant::now();
            let mut last_progress_report = std::time::Instant::now();
            let mut last_progress_count = 0usize;
            let progress_interval = std::time::Duration::from_secs(5);

            // Endgame mode: when all pieces have been requested (none pending),
            // broadcast remaining in-flight pieces to all workers to finish faster.
            // See: https://wiki.theory.org/BitTorrentSpecification#End_Game
            let mut endgame_mode = false;

            // Wait briefly for workers to report their bitfields
            let bitfield_wait = tokio::time::sleep(std::time::Duration::from_millis(500));
            tokio::pin!(bitfield_wait);
            let mut initial_bitfields_collected = false;

            while completed_count < num_pieces {
                // Collect any new bitfield reports from workers
                loop {
                    let recv_result = if !initial_bitfields_collected {
                        // During initial wait, use select to also respect the timeout
                        tokio::select! {
                            biased;
                            result = bitfield_rx.recv() => result,
                            () = &mut bitfield_wait => {
                                initial_bitfields_collected = true;
                                // Sort pieces by rarity (rarest first)
                                pending_pieces.sort_by_key(|&p| piece_availability[p as usize]);
                                if !worker_bitfields.is_empty() {
                                    eprintln!("Collected bitfields from {} workers, using rarest-first selection", worker_bitfields.len());
                                }
                                None
                            }
                        }
                    } else {
                        bitfield_rx.try_recv().ok()
                    };

                    match recv_result {
                        Some((worker_id, bitfield)) => {
                            // Update availability counts
                            for (piece_idx, availability) in piece_availability.iter_mut().enumerate().take(num_pieces) {
                                if bitfield.has_piece(piece_idx as u32) {
                                    *availability += 1;
                                }
                            }
                            worker_bitfields.insert(worker_id, bitfield);
                        }
                        None => break,
                    }
                }

                // Check if we should enter endgame mode:
                // Enter when all pieces have been requested (pending is empty, all in-flight)
                if !endgame_mode && pending_pieces.is_empty() && !in_flight.is_empty() {
                    endgame_mode = true;
                    eprintln!(
                        "Entering endgame mode with {} pieces in-flight",
                        in_flight.len()
                    );
                }

                if endgame_mode {
                    // In endgame mode: broadcast all in-flight pieces to ALL workers
                    // Workers will skip pieces that are already completed
                    let all_remaining: Vec<u32> = in_flight.iter().copied().collect();

                    for &piece_index in &all_remaining {
                        // Try to send to all workers (not just capable ones)
                        for tx in &worker_txs {
                            let _ = tx.try_send(piece_index);
                        }
                    }
                    // Move all pending to in_flight since they're now being worked on
                    // This should be empty anyway in endgame mode so it's technically dead code
                    for piece in pending_pieces.drain(..) {
                        in_flight.insert(piece);
                    }
                } else {
                    // Normal mode: assign pending pieces to workers that have them (rarest first)
                    let mut assigned_indices = Vec::new();
                    for (pending_idx, &piece_index) in pending_pieces.iter().enumerate() {
                        if in_flight.contains(&piece_index) {
                            continue;
                        }

                        // Find a worker that has this piece
                        if let Some(assigned) = Self::try_assign_piece_to_capable_worker(
                            piece_index,
                            &worker_txs,
                            &worker_bitfields,
                        )
                        .await
                            && assigned
                        {
                            in_flight.insert(piece_index);
                            assigned_indices.push(pending_idx);
                            consecutive_failures = 0;
                        }
                    }

                    // Remove assigned pieces from pending (in reverse to preserve indices)
                    for idx in assigned_indices.into_iter().rev() {
                        pending_pieces.remove(idx);
                    }
                }

                // Wait for completion, retry, or bitfield events
                tokio::select! {
                    Some(completed_piece) = done_rx.recv() => {
                        completed_count += 1;
                        in_flight.remove(&completed_piece);
                        consecutive_failures = 0;

                        // Report progress periodically
                        let elapsed = last_progress_report.elapsed();
                        if elapsed >= progress_interval {
                            let percent = (completed_count as f64 / num_pieces as f64) * 100.0;
                            let downloaded_bytes = (completed_count as f64 / num_pieces as f64) * total_length as f64;

                            // Calculate speed based on pieces downloaded since last report
                            let pieces_since_last = completed_count - last_progress_count;
                            let bytes_since_last = (pieces_since_last as f64 / num_pieces as f64) * total_length as f64;
                            let speed_mbps = bytes_since_last / elapsed.as_secs_f64() / 1_000_000.0;

                            // Calculate overall average speed
                            let total_elapsed = download_start.elapsed().as_secs_f64();
                            let avg_speed_mbps = if total_elapsed > 0.0 {
                                downloaded_bytes / total_elapsed / 1_000_000.0
                            } else {
                                0.0
                            };

                            eprintln!(
                                "Progress: {:.1}% ({}/{} pieces, {:.1} MB) - {:.2} MB/s (avg: {:.2} MB/s)",
                                percent,
                                completed_count,
                                num_pieces,
                                downloaded_bytes / 1_000_000.0,
                                speed_mbps,
                                avg_speed_mbps
                            );
                            last_progress_report = std::time::Instant::now();
                            last_progress_count = completed_count;
                        }
                    }
                    Some(piece_index) = retry_rx.recv() => {
                        if endgame_mode {
                            // In endgame, piece stays in in_flight and will be re-broadcast
                            // Don't count as failure since other workers are also trying
                        } else {
                            // Remove from in-flight and add back to pending
                            in_flight.remove(&piece_index);
                            pending_pieces.push(piece_index);
                            // Re-sort by rarity
                            pending_pieces.sort_by_key(|&p| piece_availability[p as usize]);
                            consecutive_failures += 1;

                            if consecutive_failures >= MAX_CONSECUTIVE_FAILURES {
                                return Err(format!(
                                    "Too many consecutive failures ({}) - likely all peers are unavailable",
                                    consecutive_failures
                                ));
                            }
                        }
                    }
                    Some((worker_id, bitfield)) = bitfield_rx.recv() => {
                        // Update availability counts for new/reconnected worker
                        // First, subtract old counts if this worker had a previous bitfield
                        if let Some(old_bf) = worker_bitfields.get(&worker_id) {
                            for (piece_idx, availability) in piece_availability.iter_mut().enumerate().take(num_pieces) {
                                if old_bf.has_piece(piece_idx as u32) {
                                    *availability = availability.saturating_sub(1);
                                }
                            }
                        }
                        // Then add new counts
                        for (piece_idx, availability) in piece_availability.iter_mut().enumerate().take(num_pieces) {
                            if bitfield.has_piece(piece_idx as u32) {
                                *availability += 1;
                            }
                        }
                        worker_bitfields.insert(worker_id, bitfield);
                        // Re-sort pending pieces by new rarity
                        pending_pieces.sort_by_key(|&p| piece_availability[p as usize]);
                    }
                    else => {
                        // All channels closed - check if we're done
                        if completed_count >= num_pieces {
                            break;
                        }
                        if !pending_pieces.is_empty() || !in_flight.is_empty() {
                            return Err(format!(
                                "All workers died with {} pieces remaining ({} pending, {} in-flight)",
                                pending_pieces.len() + in_flight.len(),
                                pending_pieces.len(),
                                in_flight.len()
                            ));
                        }
                        break;
                    }
                }
            }

            eprintln!(
                "Download complete: {}/{} pieces",
                completed_count, num_pieces
            );

            drop(worker_txs);
            Ok(())
        });

        // Wait for distributor and all workers to finish
        let distributor_result = distributor_handle
            .await
            .unwrap_or_else(|e| Err(e.to_string()));

        // Give workers a short time to finish gracefully, then abandon stragglers
        // (they may be stuck on slow/dead peer connections)
        let worker_shutdown_timeout = Duration::from_secs(2);
        for handle in handles {
            let _ = tokio::time::timeout(worker_shutdown_timeout, handle).await;
        }

        // Propagate distributor error before attempting assembly
        if let Err(e) = distributor_result {
            return Err(BitTorrentError::Protocol(format!(
                "Distributor error: {}",
                e
            )));
        }

        let completed = self.completed_pieces.lock().await;
        Self::assemble_pieces(&completed, self.num_pieces, self.total_length)
    }

    /// Try to assign a piece to a worker that has it.
    /// Returns Some(true) if assigned, Some(false) if no capable worker could accept it,
    /// None if no workers have this piece at all.
    async fn try_assign_piece_to_capable_worker(
        piece_index: u32,
        worker_txs: &[mpsc::Sender<u32>],
        worker_bitfields: &HashMap<usize, Bitfield>,
    ) -> Option<bool> {
        // If we have no bitfield info yet, fall back to trying all workers
        if worker_bitfields.is_empty() {
            for tx in worker_txs {
                if tx.try_send(piece_index).is_ok() {
                    return Some(true);
                }
            }
            return Some(false);
        }

        // Find workers that have this piece
        let capable_workers: Vec<usize> = worker_bitfields
            .iter()
            .filter(|(_, bf)| bf.has_piece(piece_index))
            .map(|(&id, _)| id)
            .collect();

        if capable_workers.is_empty() {
            // No known worker has this piece - try all workers as fallback
            // (they might be seeds or have received the piece via Have messages)
            for tx in worker_txs {
                if tx.try_send(piece_index).is_ok() {
                    return Some(true);
                }
            }
            return Some(false);
        }

        // Try to assign to a capable worker
        for worker_id in capable_workers {
            if worker_id < worker_txs.len() && worker_txs[worker_id].try_send(piece_index).is_ok() {
                return Some(true);
            }
        }

        Some(false)
    }

    /// Spawns peer workers and returns their channel senders and join handles.
    fn spawn_peer_workers(
        peers: Vec<PeerAddr>,
        shared: Arc<SharedDownloadContext>,
        retry_tx: mpsc::Sender<u32>,
        done_tx: mpsc::Sender<u32>,
        bitfield_tx: mpsc::Sender<(usize, Bitfield)>,
    ) -> (Vec<mpsc::Sender<u32>>, Vec<tokio::task::JoinHandle<()>>) {
        let mut worker_txs = Vec::new();
        let mut handles = Vec::new();

        for (worker_id, peer_addr) in peers.into_iter().enumerate() {
            let (work_tx, work_rx) = mpsc::channel::<u32>(32);
            worker_txs.push(work_tx);

            let shared = Arc::clone(&shared);
            let retry_tx = retry_tx.clone();
            let done_tx = done_tx.clone();
            let bitfield_tx = bitfield_tx.clone();

            handles.push(tokio::spawn(async move {
                peer_worker(PeerWorkerContext {
                    worker_id,
                    peer_addr,
                    shared,
                    work_rx,
                    retry_tx,
                    done_tx,
                    bitfield_tx,
                })
                .await
            }));
        }

        (worker_txs, handles)
    }

    /// Assemble completed pieces into full file data.
    fn assemble_pieces(
        completed: &HashMap<u32, Vec<u8>>,
        num_pieces: usize,
        total_length: u64,
    ) -> Result<Vec<u8>, BitTorrentError> {
        if completed.len() != num_pieces {
            return Err(BitTorrentError::IncompleteDownload {
                got: completed.len(),
                expected: num_pieces,
            });
        }

        let mut full_data = Vec::with_capacity(total_length as usize);
        for piece_index in 0..num_pieces as u32 {
            let piece_data = completed.get(&piece_index).ok_or_else(|| {
                BitTorrentError::Protocol(format!("Missing piece {}", piece_index))
            })?;
            full_data.extend_from_slice(piece_data);
        }
        Ok(full_data)
    }
}

/// Context containing all the data needed by a peer worker.
pub struct PeerWorkerContext {
    /// Unique identifier for this worker.
    pub worker_id: usize,
    /// The peer's address.
    pub peer_addr: PeerAddr,
    /// Shared download context.
    pub shared: Arc<SharedDownloadContext>,
    /// Channel to receive piece indices to download.
    pub work_rx: mpsc::Receiver<u32>,
    /// Channel to send failed pieces for retry.
    pub retry_tx: mpsc::Sender<u32>,
    /// Channel to signal piece completion (sends the completed piece index).
    pub done_tx: mpsc::Sender<u32>,
    /// Channel to report peer's bitfield to the distributor.
    pub bitfield_tx: mpsc::Sender<(usize, Bitfield)>,
}

/// Worker that downloads pieces from a single peer.
pub async fn peer_worker(mut ctx: PeerWorkerContext) {
    // Try to set up the peer session
    let mut session = match PeerSession::ready_to_download(
        &ctx.peer_addr,
        &ctx.shared.info_hash,
        ctx.shared.num_pieces,
    )
    .await
    {
        Ok(s) => s,
        Err(e) => {
            eprintln!("Failed to connect to peer {}: {}", ctx.peer_addr, e);
            // Drain channel and re-queue all pieces before exiting
            drain_and_requeue(&mut ctx.work_rx, &ctx.retry_tx).await;
            return;
        }
    };

    // Report the peer's bitfield to the distributor for rarest-first selection
    let peer_bitfield = session.state().bitfield.clone();
    let _ = ctx.bitfield_tx.send((ctx.worker_id, peer_bitfield)).await;

    while let Some(piece_index) = ctx.work_rx.recv().await {
        // Check if the peer actually has this piece
        if !session.state().bitfield.has_piece(piece_index) {
            // Peer doesn't have this piece, re-queue it for another worker
            let _ = ctx.retry_tx.send(piece_index).await;
            continue;
        }

        // Check if this piece was already completed by another worker
        {
            let completed = ctx.shared.completed_pieces.lock().await;
            if completed.contains_key(&piece_index) {
                continue;
            }
        }

        // Calculate piece length
        let piece_length = calculate_piece_length(
            piece_index,
            ctx.shared.num_pieces,
            ctx.shared.total_length,
            ctx.shared.nominal_piece_length,
        );

        // Convert piece_length to u32, re-queue if it somehow exceeds u32::MAX
        let piece_length_u32: u32 = match piece_length.try_into() {
            Ok(len) => len,
            Err(_) => {
                eprintln!(
                    "Piece {} has invalid length {} (exceeds u32::MAX), re-queuing",
                    piece_index, piece_length
                );
                let _ = ctx.retry_tx.send(piece_index).await;
                continue;
            }
        };

        // Attempt to download the piece
        match session.download_piece(piece_index, piece_length_u32).await {
            Ok(piece_data) => {
                // Verify piece hash
                let expected_hash = &ctx.shared.pieces_hashes[piece_index as usize];
                if verify_piece_hash(&piece_data, expected_hash, piece_index).is_ok() {
                    // Success! Store the piece and notify
                    let mut completed = ctx.shared.completed_pieces.lock().await;
                    if let std::collections::hash_map::Entry::Vacant(e) =
                        completed.entry(piece_index)
                    {
                        e.insert(piece_data);
                        let _ = ctx.done_tx.send(piece_index).await;
                    }
                } else {
                    // Hash mismatch, put piece back in queue
                    eprintln!(
                        "Piece {} hash mismatch from peer {}, re-queuing",
                        piece_index, ctx.peer_addr
                    );
                    let _ = ctx.retry_tx.send(piece_index).await;
                }
            }
            Err(e) => {
                // Download failed, put piece back in queue
                eprintln!(
                    "Failed to download piece {} from peer {}: {}, re-queuing",
                    piece_index, ctx.peer_addr, e
                );
                let _ = ctx.retry_tx.send(piece_index).await;

                // Small backoff before reconnecting to avoid hammering the peer
                tokio::time::sleep(Duration::from_millis(500)).await;

                // Try to reconnect
                match PeerSession::ready_to_download(
                    &ctx.peer_addr,
                    &ctx.shared.info_hash,
                    ctx.shared.num_pieces,
                )
                .await
                {
                    Ok(s) => {
                        session = s;
                        // Report updated bitfield after reconnection
                        let peer_bitfield = session.state().bitfield.clone();
                        let _ = ctx.bitfield_tx.send((ctx.worker_id, peer_bitfield)).await;
                    }
                    Err(_) => {
                        // Can't reconnect, drain remaining work and re-queue before exiting
                        drain_and_requeue(&mut ctx.work_rx, &ctx.retry_tx).await;
                        return;
                    }
                }
            }
        }
    }
}

/// Drains all pending pieces from a worker's channel and re-queues them for retry.
async fn drain_and_requeue(work_rx: &mut mpsc::Receiver<u32>, retry_tx: &mpsc::Sender<u32>) {
    while let Ok(piece_index) = work_rx.try_recv() {
        let _ = retry_tx.send(piece_index).await;
    }
}
