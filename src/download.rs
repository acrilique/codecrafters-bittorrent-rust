//! Download coordination and multi-peer management.
//!
//! Implements piece selection strategies from the BitTorrent economics paper:
//! - **Rarest First**: Prioritize pieces that fewest peers have
//! - **Availability Check**: Only assign pieces to workers that have them

use std::{collections::HashMap, path::PathBuf, sync::Arc, time::Duration};

use tokio::sync::{Mutex, mpsc};

use crate::{
    BitTorrentError,
    peer::PeerSession,
    piece::{calculate_piece_length, verify_piece_hash},
    torrent::{ParsedTorrent, StreamingFileWriter, TorrentInfo},
    types::{Bitfield, InfoHash, PeerAddr},
};

/// Streaming download context that writes pieces to disk as they are downloaded.
///
/// This doesn't keep pieces in memory, which is critical for downloading large files.
pub struct StreamingDownloadContext {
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
    /// The streaming file writer.
    pub file_writer: Arc<StreamingFileWriter>,
    /// Set of completed piece indices (for deduplication).
    pub completed_indices: Arc<Mutex<std::collections::HashSet<u32>>>,
}

impl StreamingDownloadContext {
    /// Creates a streaming context from a parsed torrent.
    pub async fn from_parsed_torrent(
        parsed: &ParsedTorrent,
        output_path: Option<PathBuf>,
    ) -> Result<Self, BitTorrentError> {
        let file_writer = StreamingFileWriter::new(parsed.info.clone(), output_path).await?;

        Ok(Self {
            info_hash: parsed.compute_info_hash(),
            pieces_hashes: Arc::new(parsed.info.pieces.clone()),
            num_pieces: parsed.num_pieces(),
            total_length: parsed.info.length as u64,
            nominal_piece_length: parsed.info.piece_length as u64,
            file_writer: Arc::new(file_writer),
            completed_indices: Arc::new(Mutex::new(std::collections::HashSet::new())),
        })
    }

    /// Creates a streaming context from torrent info and info hash.
    pub async fn from_info(
        info: TorrentInfo,
        info_hash: InfoHash,
        output_path: Option<PathBuf>,
    ) -> Result<Self, BitTorrentError> {
        let total_length = info.length as u64;
        let nominal_piece_length = info.piece_length as u64;
        let num_pieces = info.num_pieces();
        let pieces_hashes = Arc::new(info.pieces.clone());

        let file_writer = StreamingFileWriter::new(info, output_path).await?;

        Ok(Self {
            info_hash,
            pieces_hashes,
            num_pieces,
            total_length,
            nominal_piece_length,
            file_writer: Arc::new(file_writer),
            completed_indices: Arc::new(Mutex::new(std::collections::HashSet::new())),
        })
    }

    /// Downloads all pieces using the provided peers, writing directly to disk.
    /// Returns the output path.
    pub async fn download_to_file(
        self: Arc<Self>,
        peers: Vec<PeerAddr>,
    ) -> Result<PathBuf, BitTorrentError> {
        let num_pieces = self.num_pieces;

        // Channels for coordination
        let (retry_tx, mut retry_rx) = mpsc::channel::<u32>(num_pieces);
        let (done_tx, mut done_rx) = mpsc::channel::<u32>(num_pieces);
        let (bitfield_tx, mut bitfield_rx) = mpsc::channel::<(usize, Bitfield)>(peers.len());

        let (worker_txs, handles) = Self::spawn_streaming_peer_workers(
            peers,
            Arc::clone(&self),
            retry_tx.clone(),
            done_tx.clone(),
            bitfield_tx,
        );

        drop(retry_tx);
        drop(done_tx);

        let total_length = self.total_length;
        let num_workers = worker_txs.len();

        let distributor_handle = tokio::spawn(async move {
            if num_workers == 0 {
                return Err("No workers available to distribute pieces".to_string());
            }

            let mut worker_bitfields: HashMap<usize, Bitfield> = HashMap::new();
            let mut piece_availability: Vec<usize> = vec![0; num_pieces];
            let mut pending_pieces: Vec<u32> = (0..num_pieces as u32).collect();
            let mut in_flight: std::collections::HashSet<u32> = std::collections::HashSet::new();
            let mut completed_count = 0;
            let mut consecutive_failures = 0;
            const MAX_CONSECUTIVE_FAILURES: usize = 500;

            let download_start = std::time::Instant::now();
            let mut last_progress_report = std::time::Instant::now();
            let mut last_progress_count = 0usize;
            let progress_interval = std::time::Duration::from_secs(5);

            let mut endgame_mode = false;

            let bitfield_wait = tokio::time::sleep(std::time::Duration::from_millis(500));
            tokio::pin!(bitfield_wait);
            let mut initial_bitfields_collected = false;

            while completed_count < num_pieces {
                loop {
                    let recv_result = if !initial_bitfields_collected {
                        tokio::select! {
                            biased;
                            result = bitfield_rx.recv() => result,
                            () = &mut bitfield_wait => {
                                initial_bitfields_collected = true;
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
                            for (piece_idx, availability) in
                                piece_availability.iter_mut().enumerate().take(num_pieces)
                            {
                                if bitfield.has_piece(piece_idx as u32) {
                                    *availability += 1;
                                }
                            }
                            worker_bitfields.insert(worker_id, bitfield);
                        }
                        None => break,
                    }
                }

                if !endgame_mode && pending_pieces.is_empty() && !in_flight.is_empty() {
                    endgame_mode = true;
                    eprintln!(
                        "Entering endgame mode with {} pieces in-flight",
                        in_flight.len()
                    );
                }

                if endgame_mode {
                    let all_remaining: Vec<u32> = in_flight.iter().copied().collect();
                    for &piece_index in &all_remaining {
                        for tx in &worker_txs {
                            let _ = tx.try_send(piece_index);
                        }
                    }
                } else {
                    let mut assigned_indices = Vec::new();
                    for (pending_idx, &piece_index) in pending_pieces.iter().enumerate() {
                        if in_flight.contains(&piece_index) {
                            continue;
                        }

                        if try_assign_piece_to_capable_worker(
                            piece_index,
                            &worker_txs,
                            &worker_bitfields,
                        ) {
                            in_flight.insert(piece_index);
                            assigned_indices.push(pending_idx);
                            consecutive_failures = 0;
                        }
                    }

                    for idx in assigned_indices.into_iter().rev() {
                        pending_pieces.remove(idx);
                    }
                }

                tokio::select! {
                    Some(completed_piece) = done_rx.recv() => {
                        completed_count += 1;
                        in_flight.remove(&completed_piece);
                        consecutive_failures = 0;

                        let elapsed = last_progress_report.elapsed();
                        if elapsed >= progress_interval {
                            let percent = (completed_count as f64 / num_pieces as f64) * 100.0;
                            let downloaded_bytes = (completed_count as f64 / num_pieces as f64) * total_length as f64;

                            let pieces_since_last = completed_count - last_progress_count;
                            let bytes_since_last = (pieces_since_last as f64 / num_pieces as f64) * total_length as f64;
                            let speed_mbps = bytes_since_last / elapsed.as_secs_f64() / 1_000_000.0;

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
                            // In endgame, piece stays in in_flight
                        } else {
                            in_flight.remove(&piece_index);
                            pending_pieces.push(piece_index);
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
                        if let Some(old_bf) = worker_bitfields.get(&worker_id) {
                            for (piece_idx, availability) in piece_availability.iter_mut().enumerate().take(num_pieces) {
                                if old_bf.has_piece(piece_idx as u32) {
                                    *availability = availability.saturating_sub(1);
                                }
                            }
                        }
                        for (piece_idx, availability) in piece_availability.iter_mut().enumerate().take(num_pieces) {
                            if bitfield.has_piece(piece_idx as u32) {
                                *availability += 1;
                            }
                        }
                        worker_bitfields.insert(worker_id, bitfield);
                        pending_pieces.sort_by_key(|&p| piece_availability[p as usize]);
                    }
                    else => {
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

        let distributor_result = distributor_handle
            .await
            .unwrap_or_else(|e| Err(e.to_string()));

        let worker_shutdown_timeout = Duration::from_secs(2);
        for handle in handles {
            let _ = tokio::time::timeout(worker_shutdown_timeout, handle).await;
        }

        if let Err(e) = distributor_result {
            return Err(BitTorrentError::Protocol(format!(
                "Distributor error: {}",
                e
            )));
        }

        // Verify all pieces were downloaded
        let completed = self.completed_indices.lock().await;
        if completed.len() != self.num_pieces {
            return Err(BitTorrentError::IncompleteDownload {
                got: completed.len(),
                expected: self.num_pieces,
            });
        }
        drop(completed);

        // Finalize the file (sync to disk, split multi-file torrents)
        // We need to extract the writer from the Arc - use try_unwrap or clone the path
        let output_path = self.file_writer.output_path().clone();

        // Finalize by unwrapping the Arc (if we're the only holder)
        match Arc::try_unwrap(self) {
            Ok(ctx) => match Arc::try_unwrap(ctx.file_writer) {
                Ok(writer) => writer.finalize().await,
                Err(_) => {
                    // Can't unwrap, just return the path (file is already synced during writes)
                    Ok(output_path)
                }
            },
            Err(_) => {
                // Can't unwrap, just return the path
                Ok(output_path)
            }
        }
    }

    /// Spawns peer workers for streaming downloads.
    fn spawn_streaming_peer_workers(
        peers: Vec<PeerAddr>,
        shared: Arc<StreamingDownloadContext>,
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
                streaming_peer_worker(StreamingPeerWorkerContext {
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
}

/// Context for a streaming peer worker.
pub struct StreamingPeerWorkerContext {
    pub worker_id: usize,
    pub peer_addr: PeerAddr,
    pub shared: Arc<StreamingDownloadContext>,
    pub work_rx: mpsc::Receiver<u32>,
    pub retry_tx: mpsc::Sender<u32>,
    pub done_tx: mpsc::Sender<u32>,
    pub bitfield_tx: mpsc::Sender<(usize, Bitfield)>,
}

/// Worker that downloads pieces and writes them directly to disk.
pub async fn streaming_peer_worker(mut ctx: StreamingPeerWorkerContext) {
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
            streaming_drain_and_requeue(&mut ctx.work_rx, &ctx.retry_tx);
            return;
        }
    };

    let peer_bitfield = session.state().bitfield.clone();
    let _ = ctx.bitfield_tx.send((ctx.worker_id, peer_bitfield)).await;

    while let Some(piece_index) = ctx.work_rx.recv().await {
        if !session.state().bitfield.has_piece(piece_index) {
            let _ = ctx.retry_tx.send(piece_index).await;
            continue;
        }

        // Check if already completed
        {
            let completed = ctx.shared.completed_indices.lock().await;
            if completed.contains(&piece_index) {
                continue;
            }
        }

        let piece_length = calculate_piece_length(
            piece_index,
            ctx.shared.num_pieces,
            ctx.shared.total_length,
            ctx.shared.nominal_piece_length,
        );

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

        match session.download_piece(piece_index, piece_length_u32).await {
            Ok(piece_data) => {
                let expected_hash = &ctx.shared.pieces_hashes[piece_index as usize];
                if verify_piece_hash(&piece_data, expected_hash, piece_index).is_ok() {
                    // Write directly to disk
                    if let Err(e) = ctx
                        .shared
                        .file_writer
                        .write_piece(piece_index, &piece_data)
                        .await
                    {
                        eprintln!(
                            "Failed to write piece {} to disk: {}, re-queuing",
                            piece_index, e
                        );
                        let _ = ctx.retry_tx.send(piece_index).await;
                        continue;
                    }

                    // Mark as completed
                    let mut completed = ctx.shared.completed_indices.lock().await;
                    if completed.insert(piece_index) {
                        let _ = ctx.done_tx.send(piece_index).await;
                    }
                } else {
                    eprintln!(
                        "Piece {} hash mismatch from peer {}, re-queuing",
                        piece_index, ctx.peer_addr
                    );
                    let _ = ctx.retry_tx.send(piece_index).await;
                }
            }
            Err(e) => {
                eprintln!(
                    "Failed to download piece {} from peer {}: {}, re-queuing",
                    piece_index, ctx.peer_addr, e
                );
                let _ = ctx.retry_tx.send(piece_index).await;

                tokio::time::sleep(Duration::from_millis(500)).await;

                match PeerSession::ready_to_download(
                    &ctx.peer_addr,
                    &ctx.shared.info_hash,
                    ctx.shared.num_pieces,
                )
                .await
                {
                    Ok(s) => {
                        session = s;
                        let peer_bitfield = session.state().bitfield.clone();
                        let _ = ctx.bitfield_tx.send((ctx.worker_id, peer_bitfield)).await;
                    }
                    Err(_) => {
                        streaming_drain_and_requeue(&mut ctx.work_rx, &ctx.retry_tx);
                        return;
                    }
                }
            }
        }
    }
}

/// Drains all pending pieces from a worker's channel and re-queues them for retry.
fn streaming_drain_and_requeue(work_rx: &mut mpsc::Receiver<u32>, retry_tx: &mpsc::Sender<u32>) {
    while let Ok(piece_index) = work_rx.try_recv() {
        let _ = retry_tx.try_send(piece_index);
    }
}

/// Try to assign a piece to a worker that has it.
/// Returns true if assigned, false if no capable worker could accept it.
fn try_assign_piece_to_capable_worker(
    piece_index: u32,
    worker_txs: &[mpsc::Sender<u32>],
    worker_bitfields: &HashMap<usize, Bitfield>,
) -> bool {
    // If we have no bitfield info yet, fall back to trying all workers
    if worker_bitfields.is_empty() {
        for tx in worker_txs {
            if tx.try_send(piece_index).is_ok() {
                return true;
            }
        }
        return false;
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
                return true;
            }
        }
        return false;
    }

    // Try to assign to a capable worker
    for worker_id in capable_workers {
        if worker_id < worker_txs.len() && worker_txs[worker_id].try_send(piece_index).is_ok() {
            return true;
        }
    }

    false
}
