//! Download coordination and multi-peer management.

use std::{collections::HashMap, path::PathBuf, sync::Arc, time::Duration};

use sha1::{Digest, Sha1};
use tokio::sync::{Mutex, mpsc};

use crate::error::BitTorrentError;
use crate::peer::PeerSession;
use crate::torrent::{ParsedTorrent, TorrentInfo, calculate_piece_length};
use crate::types::{InfoHash, PeerAddr};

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
    pub async fn download_all(
        self: Arc<Self>,
        peers: Vec<PeerAddr>,
    ) -> Result<Vec<u8>, BitTorrentError> {
        let num_pieces = self.num_pieces;

        let (retry_tx, mut retry_rx) = mpsc::channel::<u32>(num_pieces);
        let (done_tx, mut done_rx) = mpsc::channel::<()>(num_pieces);

        let (worker_txs, handles) =
            Self::spawn_peer_workers(peers, Arc::clone(&self), retry_tx.clone(), done_tx.clone());

        // Drop the original senders so channels close when all workers are done
        drop(retry_tx);
        drop(done_tx);

        // Distribute work to peers in round-robin fashion
        let total_length = self.total_length;
        let distributor_handle = tokio::spawn(async move {
            let num_workers = worker_txs.len();
            if num_workers == 0 {
                return Err("No workers available to distribute pieces".to_string());
            }

            let mut worker_idx = 0;
            let mut pending_pieces: std::collections::VecDeque<u32> =
                (0..num_pieces as u32).collect();

            // Track completion and handle retries
            let mut completed_count = 0;
            let mut consecutive_failures = 0;
            const MAX_CONSECUTIVE_FAILURES: usize = 500;
            
            // Progress and speed tracking
            let download_start = std::time::Instant::now();
            let mut last_progress_report = std::time::Instant::now();
            let mut last_progress_count = 0usize;
            let progress_interval = std::time::Duration::from_secs(5);

            while completed_count < num_pieces {
                // Try to assign pending pieces to workers
                while let Some(&piece_index) = pending_pieces.front() {
                    let (next_idx, success) =
                        Self::try_assign_piece(piece_index, &worker_txs, worker_idx).await;
                    worker_idx = next_idx;
                    if success {
                        pending_pieces.pop_front();
                        consecutive_failures = 0;
                    } else {
                        // No workers available right now, break and wait for events
                        break;
                    }
                }

                // Wait for completion or retry events
                tokio::select! {
                    Some(()) = done_rx.recv() => {
                        completed_count += 1;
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
                        // Add back to pending queue
                        pending_pieces.push_back(piece_index);
                        consecutive_failures += 1;
                        
                        if consecutive_failures >= MAX_CONSECUTIVE_FAILURES {
                            return Err(format!(
                                "Too many consecutive failures ({}) - likely all peers are unavailable",
                                consecutive_failures
                            ));
                        }
                    }
                    else => {
                        // All channels closed - check if we're done
                        if completed_count >= num_pieces {
                            break;
                        }
                        if !pending_pieces.is_empty() {
                            return Err(format!(
                                "All workers died with {} pieces remaining",
                                pending_pieces.len()
                            ));
                        }
                        break;
                    }
                }
            }
            
            eprintln!("Download complete: {}/{} pieces", completed_count, num_pieces);

            drop(worker_txs);
            Ok(())
        });

        // Wait for distributor and all workers to finish
        let distributor_result = distributor_handle
            .await
            .unwrap_or_else(|e| Err(e.to_string()));

        for handle in handles {
            if let Err(e) = handle.await {
                eprintln!("Worker error: {}", e);
            }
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

    /// Try to assign a piece to any available worker in round-robin fashion.
    /// Returns the next worker index to try and whether assignment succeeded.
    async fn try_assign_piece(
        piece_index: u32,
        worker_txs: &[mpsc::Sender<u32>],
        start_idx: usize,
    ) -> (usize, bool) {
        let num_workers = worker_txs.len();
        let mut idx = start_idx;
        for _ in 0..num_workers {
            if worker_txs[idx].send(piece_index).await.is_ok() {
                return ((idx + 1) % num_workers, true);
            }
            idx = (idx + 1) % num_workers;
        }
        (idx, false)
    }

    /// Spawns peer workers and returns their channel senders and join handles.
    fn spawn_peer_workers(
        peers: Vec<PeerAddr>,
        shared: Arc<SharedDownloadContext>,
        retry_tx: mpsc::Sender<u32>,
        done_tx: mpsc::Sender<()>,
    ) -> (Vec<mpsc::Sender<u32>>, Vec<tokio::task::JoinHandle<()>>) {
        let mut worker_txs = Vec::new();
        let mut handles = Vec::new();

        for peer_addr in peers {
            let (work_tx, work_rx) = mpsc::channel::<u32>(32);
            worker_txs.push(work_tx);

            let shared = Arc::clone(&shared);
            let retry_tx = retry_tx.clone();
            let done_tx = done_tx.clone();

            handles.push(tokio::spawn(async move {
                peer_worker(PeerWorkerContext {
                    peer_addr,
                    shared,
                    work_rx,
                    retry_tx,
                    done_tx,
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
    /// The peer's address.
    pub peer_addr: PeerAddr,
    /// Shared download context.
    pub shared: Arc<SharedDownloadContext>,
    /// Channel to receive piece indices to download.
    pub work_rx: mpsc::Receiver<u32>,
    /// Channel to send failed pieces for retry.
    pub retry_tx: mpsc::Sender<u32>,
    /// Channel to signal piece completion.
    pub done_tx: mpsc::Sender<()>,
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

    while let Some(piece_index) = ctx.work_rx.recv().await {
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
                let computed_hash = Sha1::digest(&piece_data);
                let expected_hash = &ctx.shared.pieces_hashes[piece_index as usize];

                if computed_hash.as_slice() == expected_hash {
                    // Success! Store the piece and notify
                    let mut completed = ctx.shared.completed_pieces.lock().await;
                    if let std::collections::hash_map::Entry::Vacant(e) =
                        completed.entry(piece_index)
                    {
                        e.insert(piece_data);
                        let _ = ctx.done_tx.send(()).await;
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
                    Ok(s) => session = s,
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
