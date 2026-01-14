//! Tracker communication module.
//!
//! This module handles communication with BitTorrent trackers to discover peers.

use rand::Rng;
use reqwest::Client;
use std::time::Duration;
use tokio::{net::UdpSocket, time::timeout};

use crate::{
    BitTorrentError,
    bencode::{BencodeValue, decode_bencode},
    types::{InfoHash, PeerAddr, PeerId},
};

/// Get peers from trackers using raw parameters (reusable for both torrent files and magnet links).
pub async fn get_peers_from_tracker(
    tracker_urls: &[String],
    info_hash: &InfoHash,
    left: u64,
) -> Result<Vec<PeerAddr>, BitTorrentError> {
    let client = Client::new();

    // Generate a random 20-byte peer ID
    let peer_id = PeerId::random();

    let url_params = format!(
        "?info_hash={}&peer_id={}&port=6881&uploaded=0&downloaded=0&left={}&compact=1",
        urlencoding::encode_binary(info_hash.as_bytes()),
        urlencoding::encode_binary(peer_id.as_bytes()),
        left
    );

    // Try UDP trackers first (lower latency, preferred by most modern trackers)
    let udp_trackers: Vec<&String> = tracker_urls
        .iter()
        .filter(|url| url.starts_with("udp://"))
        .collect();

    let mut last_error: Option<BitTorrentError> = None;
    for tracker_url in udp_trackers {
        match get_udp_peers(tracker_url, info_hash, &peer_id, left).await {
            Ok(peers) => return Ok(peers),
            Err(e) => last_error = Some(e),
        }
    }

    // Fall back to HTTP/HTTPS trackers if UDP failed or weren't available
    let http_trackers: Vec<&String> = tracker_urls
        .iter()
        .filter(|url| url.starts_with("http://") || url.starts_with("https://"))
        .collect();

    for tracker_url in http_trackers {
        let url = format!("{}{}", tracker_url, url_params);

        match client.get(&url).send().await {
            Ok(response) => match response.bytes().await {
                Ok(response_bytes) => {
                    let mut slice: &[u8] = &response_bytes;
                    match decode_bencode(&mut slice) {
                        Ok(BencodeValue::Dictionary(dict)) => {
                            // Check for tracker error response
                            if let Some(BencodeValue::ByteString(failure)) =
                                dict.get(b"failure reason".as_slice())
                            {
                                last_error = Some(BitTorrentError::Tracker(format!(
                                    "Tracker error: {}",
                                    String::from_utf8_lossy(failure)
                                )));
                                continue;
                            }

                            let mut peer_list = Vec::new();

                            // Check for IPv4 peers (compact format: 6 bytes per peer)
                            if let Some(BencodeValue::ByteString(peers)) =
                                dict.get(b"peers".as_slice())
                            {
                                for chunk in peers.chunks(6) {
                                    if let Ok(addr) = PeerAddr::from_compact(chunk) {
                                        peer_list.push(addr);
                                    }
                                }
                            }

                            // Check for IPv6 peers (compact format: 18 bytes per peer)
                            if let Some(BencodeValue::ByteString(peers6)) =
                                dict.get(b"peers6".as_slice())
                            {
                                for chunk in peers6.chunks(18) {
                                    if let Ok(addr) = PeerAddr::from_compact_v6(chunk) {
                                        peer_list.push(addr);
                                    }
                                }
                            }

                            if !peer_list.is_empty() {
                                return Ok(peer_list);
                            } else {
                                last_error = Some(BitTorrentError::Tracker(
                                    "Tracker response missing 'peers' and 'peers6' fields"
                                        .to_string(),
                                ));
                            }
                        }
                        Ok(_) => {
                            last_error = Some(BitTorrentError::Tracker(
                                "Tracker response is not a dictionary".to_string(),
                            ));
                        }
                        Err(e) => {
                            last_error = Some(BitTorrentError::Tracker(format!(
                                "Failed to decode tracker response: {}",
                                e
                            )));
                        }
                    }
                }
                Err(e) => last_error = Some(BitTorrentError::Http(e)),
            },
            Err(e) => last_error = Some(BitTorrentError::Http(e)),
        }
    }

    // If no trackers worked, return an error
    if let Some(e) = last_error {
        return Err(e);
    }
    Err(BitTorrentError::NoTrackers)
}

/// Get peers from a UDP tracker.
async fn get_udp_peers(
    tracker_url: &str,
    info_hash: &InfoHash,
    peer_id: &PeerId,
    left: u64,
) -> Result<Vec<PeerAddr>, BitTorrentError> {
    // 1. Parse UDP URL
    let url_part = tracker_url
        .strip_prefix("udp://")
        .ok_or_else(|| BitTorrentError::Tracker("Invalid UDP URL".to_string()))?;
    // Remove any path part (e.g. /announce)
    let host_port = url_part.split('/').next().unwrap_or(url_part);

    // 2. Bind UDP socket
    let socket = UdpSocket::bind("0.0.0.0:0").await?;
    socket.connect(host_port).await?;

    // 3. Connect Request
    let protocol_id: u64 = 0x41727101980;
    let action_connect: u32 = 0;
    let transaction_id: u32 = rand::rng().random();

    let mut connect_req = Vec::with_capacity(16);
    connect_req.extend_from_slice(&protocol_id.to_be_bytes());
    connect_req.extend_from_slice(&action_connect.to_be_bytes());
    connect_req.extend_from_slice(&transaction_id.to_be_bytes());

    socket.send(&connect_req).await?;

    // Wait for response with timeout
    let mut buf = vec![0u8; 1024];
    let (len, _) = timeout(Duration::from_secs(5), socket.recv_from(&mut buf))
        .await
        .map_err(|_| BitTorrentError::Timeout("UDP connect".to_string()))??;

    let resp = &buf[..len];
    if resp.len() < 16 {
        return Err(BitTorrentError::Tracker(
            "Invalid connect response length".to_string(),
        ));
    }

    let action = u32::from_be_bytes(resp[0..4].try_into().unwrap());
    let res_transaction_id = u32::from_be_bytes(resp[4..8].try_into().unwrap());

    if res_transaction_id != transaction_id {
        return Err(BitTorrentError::Tracker(
            "Transaction ID mismatch".to_string(),
        ));
    }
    if action != 0 {
        return Err(BitTorrentError::Tracker(format!(
            "Connect failed with action {}",
            action
        )));
    }

    let connection_id = u64::from_be_bytes(resp[8..16].try_into().unwrap());

    // 4. Announce Request
    let action_announce: u32 = 1;
    let transaction_id_announce: u32 = rand::rng().random();
    // Default values
    let downloaded: u64 = 0;
    let uploaded: u64 = 0;
    let event: u32 = 0; // none
    let ip_address: u32 = 0;
    let key: u32 = rand::rng().random();
    let num_want: i32 = -1;
    let port: u16 = 6881;

    let mut announce_req = Vec::with_capacity(98);
    announce_req.extend_from_slice(&connection_id.to_be_bytes());
    announce_req.extend_from_slice(&action_announce.to_be_bytes());
    announce_req.extend_from_slice(&transaction_id_announce.to_be_bytes());
    announce_req.extend_from_slice(info_hash.as_bytes());
    announce_req.extend_from_slice(peer_id.as_bytes());
    announce_req.extend_from_slice(&downloaded.to_be_bytes());
    announce_req.extend_from_slice(&left.to_be_bytes());
    announce_req.extend_from_slice(&uploaded.to_be_bytes());
    announce_req.extend_from_slice(&event.to_be_bytes());
    announce_req.extend_from_slice(&ip_address.to_be_bytes());
    announce_req.extend_from_slice(&key.to_be_bytes());
    announce_req.extend_from_slice(&num_want.to_be_bytes());
    announce_req.extend_from_slice(&port.to_be_bytes());

    socket.send(&announce_req).await?;

    // Wait for response
    let (len, _) = timeout(Duration::from_secs(5), socket.recv_from(&mut buf))
        .await
        .map_err(|_| BitTorrentError::Timeout("UDP announce".to_string()))??;

    let resp = &buf[..len];
    if resp.len() < 20 {
        return Err(BitTorrentError::Tracker(
            "Invalid announce response length".to_string(),
        ));
    }

    let action = u32::from_be_bytes(resp[0..4].try_into().unwrap());
    let res_transaction_id = u32::from_be_bytes(resp[4..8].try_into().unwrap());

    if res_transaction_id != transaction_id_announce {
        return Err(BitTorrentError::Tracker(
            "Transaction ID mismatch".to_string(),
        ));
    }
    if action != 1 {
        return Err(BitTorrentError::Tracker(format!(
            "Announce failed with action {}",
            action
        )));
    }

    // Parse peers
    // Offset 20 starts peers list (IP 4 bytes, Port 2 bytes)
    let peers_data = &resp[20..];
    let mut peers = Vec::new();

    for chunk in peers_data.chunks(6) {
        if chunk.len() < 6 {
            break;
        }
        if let Ok(addr) = PeerAddr::from_compact(chunk) {
            peers.push(addr);
        }
    }

    Ok(peers)
}
