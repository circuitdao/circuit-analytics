use std::{
    collections::{HashMap, HashSet},
    error::Error,
    io,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use axum::{
    Json, Router,
    extract::{Query, State},
    http::StatusCode,
    routing::get,
};

use chia_wallet_sdk::{
    chia::{
        protocol::{
            ChiaProtocolMessage, Coin, CoinSpend, NewPeakWallet, RejectAdditionsRequest,
            RejectBlockHeaders, RejectCoinState, RejectRemovalsRequest, RequestAdditions,
            RequestBlockHeaders, RequestCoinState, RequestRemovals, RespondAdditions,
            RespondBlockHeaders, RespondCoinState, RespondRemovals,
        },
        traits::Streamable,
    },
    client::{Network, Peer, PeerOptions, connect_peer, create_rustls_connector, load_ssl_cert},
    prelude::Bytes32,
};

use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use tokio::{
    sync::{Mutex, RwLock},
    task::JoinSet,
    time::{sleep, timeout},
};

type ClientResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

const MAX_PEERS: usize = 10;
const MAX_CONCURRENT_PUZZLE_REQUESTS: usize = 30;
const MAX_CONSECUTIVE_REJECTIONS: usize = 5;
const MAX_CONCURRENT_HEADER_REQUESTS: usize = 30;
const HEADER_CHUNK_SIZE: u32 = 30;

const PEER_CONNECT_TIMEOUT: u64 = 20;
const PEER_RECONNECT_DELAY: u64 = 10;
const PEER_DISCOVERY_TIMEOUT: u64 = 15;
const PEER_WAIT_INTERVAL_MS: u64 = 10;

#[derive(Clone)]
struct Peak {
    height: u32,
    weight: u128,
    header_hash: String,
}

struct PeerSlot {
    address: RwLock<SocketAddr>,
    peer: Mutex<Option<Peer>>,
    connected: AtomicBool,
    busy: AtomicBool,
    generation: AtomicU64,
    rejections: AtomicUsize,
    peak: RwLock<Option<Peak>>,
}

// Holds a peer exclusively until the reservation is dropped.
struct PeerReservation {
    slot: Arc<PeerSlot>,
    index: usize,
}

impl Drop for PeerReservation {
    fn drop(&mut self) {
        self.slot.busy.store(false, Ordering::Release);
    }
}

struct PeerManager {
    peers: Vec<Arc<PeerSlot>>,
    next_peer: AtomicUsize,
    cert_path: String,
    key_path: String,
    peak: Arc<RwLock<Peak>>,
    discovery_lock: Mutex<()>,
}

pub struct FullNodeRpcClient {
    manager: Arc<PeerManager>,
    peak: Arc<RwLock<Peak>>,
    headers: Arc<RwLock<HashMap<String, u32>>>,
}

impl PeerManager {
    // Record an explicit protocol rejection.
    // Disconnect the peer after MAX_CONSECUTIVE_REJECTIONS.
    async fn record_rejection(&self, slot: &Arc<PeerSlot>, index: usize, reason: &str) {
        let count = slot.rejections.fetch_add(1, Ordering::SeqCst) + 1;

        eprintln!(
            "Peer {} rejected request ({}/{} consecutive): {}",
            index, count, MAX_CONSECUTIVE_REJECTIONS, reason
        );

        if count >= MAX_CONSECUTIVE_REJECTIONS {
            let address = *slot.address.read().await;

            eprintln!(
                "Disconnecting peer {} ({}) after {} consecutive rejections",
                index, address, count
            );

            slot.connected.store(false, Ordering::SeqCst);

            if let Some(peer) = slot.peer.lock().await.take() {
                if let Err(e) = peer.close().await {
                    eprintln!("Error closing rejected peer {}: {}", index, e);
                }
            }

            slot.rejections.store(0, Ordering::SeqCst);
        }
    }

    // Reset the consecutive rejection counter after a successful request.
    fn record_success(&self, slot: &Arc<PeerSlot>) {
        slot.rejections.store(0, Ordering::SeqCst);
    }

    async fn discover_replacement(&self, slot: &Arc<PeerSlot>) -> ClientResult<Option<SocketAddr>> {
        let _discovery_guard = self.discovery_lock.lock().await;

        let old_address = *slot.address.read().await;

        println!("Discovering replacement for peer {}...", old_address);

        let network = Network::default_mainnet();

        let addresses: Vec<SocketAddr> = timeout(
            Duration::from_secs(PEER_DISCOVERY_TIMEOUT),
            network.lookup_all(Duration::from_secs(5), 2),
        )
        .await
        .map_err(|e| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                format!("Peer discovery timed out: {e}"),
            )
        })?;

        for address in addresses.into_iter().filter(|a| a.is_ipv4()) {
            if address == old_address {
                continue;
            }

            let mut assigned = false;

            for other in &self.peers {
                if Arc::ptr_eq(other, slot) {
                    continue;
                }

                if *other.address.read().await == address {
                    assigned = true;
                    break;
                }
            }

            if assigned {
                continue;
            }

            println!(
                "Found replacement peer: {} (replacing {})",
                address, old_address
            );

            return Ok(Some(address));
        }

        eprintln!("No unused replacement peer found for {}", old_address);

        Ok(None)
    }

    async fn connect_slot(self: &Arc<Self>, slot: Arc<PeerSlot>) -> ClientResult<()> {
        let address = *slot.address.read().await;

        let cert = load_ssl_cert(&self.cert_path, &self.key_path)?;
        let connector = create_rustls_connector(&cert)?;

        println!("Connecting to {}...", address);

        let connection = timeout(
            Duration::from_secs(PEER_CONNECT_TIMEOUT),
            connect_peer(
                "mainnet".to_string(),
                connector,
                address,
                PeerOptions::default(),
            ),
        )
        .await
        .map_err(|e| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                format!("Peer connection timed out: {e}"),
            )
        })??;

        let (peer, mut receiver) = connection;

        let generation = {
            let mut current = slot.peer.lock().await;

            if let Some(old_peer) = current.take() {
                let _ = old_peer.close().await;
            }

            *current = Some(peer);

            slot.generation.fetch_add(1, Ordering::SeqCst) + 1
        };

        slot.connected.store(true, Ordering::SeqCst);
        slot.rejections.store(0, Ordering::SeqCst);

        // A new connection must announce its own peak before it is used
        // for requests that require a chain-state anchor.
        *slot.peak.write().await = None;

        println!("Peer connected: {}", address);

        let slot_rx = slot.clone();
        let peak_rx = self.peak.clone();

        tokio::spawn(async move {
            while let Some(message) = receiver.recv().await {
                if message.msg_type == NewPeakWallet::msg_type() {
                    match NewPeakWallet::from_bytes(message.data.as_ref()) {
                        Ok(new_peak) => {
                            let peer_peak = Peak {
                                height: new_peak.height,
                                weight: new_peak.weight,
                                header_hash: hex::encode(new_peak.header_hash),
                            };

                            // Save the peak announced by this specific peer.
                            {
                                let mut peak = slot_rx.peak.write().await;

                                if peak
                                    .as_ref()
                                    .map_or(true, |current| peer_peak.weight >= current.weight)
                                {
                                    *peak = Some(peer_peak.clone());
                                }
                            }

                            // Also maintain the global peak for status reporting.
                            {
                                let mut peak = peak_rx.write().await;

                                if peer_peak.weight >= peak.weight {
                                    peak.height = peer_peak.height;
                                    peak.weight = peer_peak.weight;
                                    peak.header_hash = peer_peak.header_hash.clone();
                                }
                            }
                        }

                        Err(e) => {
                            eprintln!("Failed to decode peak from {}: {}", address, e);
                        }
                    }
                }
            }

            if slot_rx.generation.load(Ordering::SeqCst) == generation {
                slot_rx.connected.store(false, Ordering::SeqCst);
                eprintln!("Peer disconnected: {}", address);
            }
        });

        Ok(())
    }

    async fn reconnect_loop(self: Arc<Self>, slot: Arc<PeerSlot>) {
        loop {
            if slot.connected.load(Ordering::SeqCst) {
                sleep(Duration::from_secs(5)).await;
                continue;
            }

            if let Some(peer) = slot.peer.lock().await.take() {
                let _ = peer.close().await;
            }

            match self.discover_replacement(&slot).await {
                Ok(Some(address)) => {
                    *slot.address.write().await = address;
                }

                Ok(None) => {
                    eprintln!(
                        "No replacement found for peer slot; retaining {}",
                        *slot.address.read().await
                    );

                    sleep(Duration::from_secs(PEER_RECONNECT_DELAY)).await;
                    continue;
                }

                Err(e) => {
                    eprintln!("Peer rediscovery failed: {}", e);

                    sleep(Duration::from_secs(PEER_RECONNECT_DELAY)).await;
                    continue;
                }
            }

            let address = *slot.address.read().await;

            match self.connect_slot(slot.clone()).await {
                Ok(()) => {
                    println!("Reconnected to {}", address);
                }

                Err(e) => {
                    slot.connected.store(false, Ordering::SeqCst);

                    eprintln!("Reconnect failed for {}: {}", address, e);

                    sleep(Duration::from_secs(PEER_RECONNECT_DELAY)).await;
                }
            }
        }
    }

    // Reserves one connected peer exclusively.
    async fn acquire_peer(&self) -> ClientResult<PeerReservation> {
        self.acquire_peer_excluding(&HashSet::new()).await
    }

    // Reserves a connected peer, excluding peers already attempted
    // for the current request.
    async fn acquire_peer_excluding(
        &self,
        excluded: &HashSet<usize>,
    ) -> ClientResult<PeerReservation> {
        let count = self.peers.len();

        if count == 0 {
            return Err(io::Error::other("No peers configured").into());
        }

        loop {
            let mut eligible = 0;

            for _ in 0..count {
                let index = self.next_peer.fetch_add(1, Ordering::Relaxed) % count;

                if excluded.contains(&index) {
                    continue;
                }

                let slot = &self.peers[index];

                if !slot.connected.load(Ordering::Acquire) {
                    continue;
                }

                eligible += 1;

                if slot
                    .busy
                    .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
                    .is_ok()
                {
                    if slot.connected.load(Ordering::Acquire) {
                        return Ok(PeerReservation {
                            slot: slot.clone(),
                            index,
                        });
                    }

                    slot.busy.store(false, Ordering::Release);
                }
            }

            if eligible == 0 {
                return Err(io::Error::other("No untried healthy peers available").into());
            }

            sleep(Duration::from_millis(PEER_WAIT_INTERVAL_MS)).await;
        }
    }

    fn connected_count(&self) -> usize {
        self.peers
            .iter()
            .filter(|slot| slot.connected.load(Ordering::SeqCst))
            .count()
    }
}

impl FullNodeRpcClient {
    pub async fn connect(cert_path: &str, key_path: &str) -> ClientResult<Self> {
        println!("Discovering Chia mainnet peers...");

        let network = Network::default_mainnet();

        let addresses: Vec<SocketAddr> = timeout(
            Duration::from_secs(15),
            network.lookup_all(Duration::from_secs(5), 2),
        )
        .await
        .map_err(|e| io::Error::new(io::ErrorKind::TimedOut, e.to_string()))?;

        let mut unique_addresses = Vec::new();

        for address in addresses.into_iter().filter(|a| a.is_ipv4()) {
            if !unique_addresses.contains(&address) {
                unique_addresses.push(address);
            }

            if unique_addresses.len() >= MAX_PEERS {
                break;
            }
        }

        if unique_addresses.is_empty() {
            return Err(io::Error::other("No IPv4 peers discovered").into());
        }

        let peak = Arc::new(RwLock::new(Peak {
            height: 0,
            weight: 0,
            header_hash: String::new(),
        }));

        let peers: Vec<Arc<PeerSlot>> = unique_addresses
            .into_iter()
            .map(|address| {
                Arc::new(PeerSlot {
                    address: RwLock::new(address),
                    peer: Mutex::new(None),
                    connected: AtomicBool::new(false),
                    busy: AtomicBool::new(false),
                    generation: AtomicU64::new(0),
                    rejections: AtomicUsize::new(0),
                    peak: RwLock::new(None),
                })
            })
            .collect();

        let manager = Arc::new(PeerManager {
            peers,
            next_peer: AtomicUsize::new(0),
            cert_path: cert_path.to_string(),
            key_path: key_path.to_string(),
            peak: peak.clone(),
            discovery_lock: Mutex::new(()),
        });

        for slot in &manager.peers {
            if let Err(e) = manager.connect_slot(slot.clone()).await {
                eprintln!(
                    "Initial connection failed for {}: {}",
                    *slot.address.read().await,
                    e
                );
            }

            let manager_clone = manager.clone();
            let slot_clone = slot.clone();

            tokio::spawn(async move {
                manager_clone.reconnect_loop(slot_clone).await;
            });
        }

        println!(
            "Peer manager started: {}/{} connected",
            manager.connected_count(),
            manager.peers.len()
        );

        Ok(Self {
            manager,
            peak,
            headers: Arc::new(RwLock::new(HashMap::new())),
        })
    }

    pub async fn get_block_headers(
        &self,
        start_height: u32,
        end_height: u32,
    ) -> ClientResult<RespondBlockHeaders> {
        if end_height <= start_height {
            return Err(io::Error::other("Invalid height range").into());
        }

        let reservation = self.manager.acquire_peer().await?;
        let slot = reservation.slot.clone();

        let request = RequestBlockHeaders {
            start_height,
            end_height: end_height - 1,
            return_filter: false,
        };

        let guard = slot.peer.lock().await;

        let peer = guard
            .as_ref()
            .ok_or_else(|| io::Error::other("Peer connection unavailable"))?;

        let result = timeout(
            Duration::from_secs(60),
            peer.request_fallible::<RespondBlockHeaders, RejectBlockHeaders, RequestBlockHeaders>(
                request,
            ),
        )
        .await;

        let response = match result {
            Ok(Ok(response)) => response,

            Ok(Err(e)) => {
                slot.connected.store(false, Ordering::SeqCst);
                return Err(e.into());
            }

            Err(e) => {
                slot.connected.store(false, Ordering::SeqCst);

                return Err(io::Error::new(io::ErrorKind::TimedOut, e.to_string()).into());
            }
        };

        match response {
            Ok(response) => {
                self.manager.record_success(&slot);
                Ok(response)
            }
            Err(e) => Err(io::Error::other(format!("Headers rejected: {e:?}")).into()),
        }
    }

    pub async fn get_block_additions(
        &self,
        height: u32,
        header_hash: Bytes32,
    ) -> ClientResult<RespondAdditions> {
        let reservation = self.manager.acquire_peer().await?;
        let slot = reservation.slot.clone();

        let request = RequestAdditions {
            height,
            header_hash: Some(header_hash),
            puzzle_hashes: None,
        };

        let guard = slot.peer.lock().await;

        let peer = guard
            .as_ref()
            .ok_or_else(|| io::Error::other("Peer connection unavailable"))?;

        let result = timeout(
            Duration::from_secs(60),
            peer.request_fallible::<RespondAdditions, RejectAdditionsRequest, RequestAdditions>(
                request,
            ),
        )
        .await;

        let response = match result {
            Ok(Ok(response)) => response,

            Ok(Err(e)) => {
                slot.connected.store(false, Ordering::SeqCst);
                return Err(e.into());
            }

            Err(e) => {
                slot.connected.store(false, Ordering::SeqCst);

                return Err(io::Error::new(io::ErrorKind::TimedOut, e.to_string()).into());
            }
        };

        match response {
            Ok(response) => {
                self.manager.record_success(&slot);
                Ok(response)
            }
            Err(e) => Err(io::Error::other(format!("Additions rejected: {e:?}")).into()),
        }
    }

    pub async fn get_coin_record_by_name(&self, coin_id: &str) -> ClientResult<Option<Value>> {
        // Decode coin ID.
        let coin_bytes = hex::decode(coin_id)?;

        let coin_id_bytes = Bytes32::try_from(coin_bytes.as_slice())
            .map_err(|_| io::Error::other("Invalid coin ID"))?;

        // Reserve a connected peer before selecting the peak.
        let reservation = self.manager.acquire_peer().await?;
        let slot = reservation.slot.clone();

        // Use the peak announced by this specific peer
        let genesis_challenge = std::env::var("GENESIS_CHALLENGE")
            .map_err(|_| io::Error::other("GENESIS_CHALLENGE is not set"))?;

        let genesis_bytes = hex::decode(genesis_challenge)?;
        let genesis_challenge = Bytes32::try_from(genesis_bytes.as_slice())
            .map_err(|_| io::Error::other("Invalid genesis challenge"))?;

        let guard = slot.peer.lock().await;

        let peer = guard
            .as_ref()
            .ok_or_else(|| io::Error::other("Peer connection unavailable"))?;

        // Request the coin state using this peer's own peak hash.
        let request = RequestCoinState {
            coin_ids: vec![coin_id_bytes],
            previous_height: None,
            header_hash: genesis_challenge,
            subscribe: false,
        };

        let result = timeout(
            Duration::from_secs(30),
            peer.request_fallible::<RespondCoinState, RejectCoinState, RequestCoinState>(request),
        )
        .await;

        let response = match result {
            Ok(Ok(Ok(response))) => response,

            Ok(Ok(Err(rejection))) => {
                return Err(io::Error::other(format!("Coin state rejected: {rejection:?}")).into());
            }

            Ok(Err(error)) => {
                slot.connected.store(false, Ordering::SeqCst);
                return Err(error.into());
            }

            Err(error) => {
                slot.connected.store(false, Ordering::SeqCst);
                return Err(io::Error::new(io::ErrorKind::TimedOut, error.to_string()).into());
            }
        };

        self.manager.record_success(&slot);

        // Find the requested coin.
        let state = response
            .coin_states
            .into_iter()
            .find(|state| state.coin.coin_id() == coin_id_bytes);

        let Some(state) = state else {
            return Ok(None);
        };

        // Return a JSON representation.
        Ok(Some(json!({
            "coin": {
                "parent_coin_info": hex::encode(state.coin.parent_coin_info),
                "puzzle_hash": hex::encode(state.coin.puzzle_hash),
                "amount": state.coin.amount
            },
            "confirmed_block_index": state.created_height,
            "spent_block_index": state.spent_height,
            "spent": state.spent_height.is_some()
        })))
    }

    // Try different peers if a peer rejects the historical removals request.
    pub async fn get_block_removals(
        &self,
        height: u32,
        header_hash: Bytes32,
    ) -> ClientResult<RespondRemovals> {
        let peer_count = self.manager.peers.len();
        let mut attempted = HashSet::new();
        let mut last_error = String::from("No peers available");

        for _ in 0..peer_count {
            let reservation = match self.manager.acquire_peer_excluding(&attempted).await {
                Ok(reservation) => reservation,
                Err(e) => {
                    last_error = e.to_string();
                    break;
                }
            };

            let index = reservation.index;
            attempted.insert(index);

            let slot = reservation.slot.clone();
            let guard = slot.peer.lock().await;

            let peer = match guard.as_ref() {
                Some(peer) => peer,
                None => {
                    slot.connected.store(false, Ordering::SeqCst);
                    last_error = "Peer connection unavailable".to_string();
                    continue;
                }
            };

            let request = RequestRemovals {
                height,
                header_hash,
                coin_names: None,
            };

            let result = timeout(
                Duration::from_secs(60),
                peer.request_fallible::<RespondRemovals, RejectRemovalsRequest, RequestRemovals>(
                    request,
                ),
            )
            .await;

            match result {
                Ok(Ok(Ok(response))) => {
                    self.manager.record_success(&slot);
                    return Ok(response);
                }

                Ok(Ok(Err(rejection))) => {
                    last_error = format!("Removals rejected: {rejection:?}");

                    eprintln!(
                        "Peer {} rejected removals at height {}: {}",
                        index, height, last_error
                    );

                    drop(guard);

                    self.manager
                        .record_rejection(&slot, index, &last_error)
                        .await;
                }

                Ok(Err(error)) => {
                    drop(guard);

                    slot.connected.store(false, Ordering::SeqCst);
                    last_error = format!("Removals request failed: {error}");

                    eprintln!(
                        "Peer {} failed removals request at height {}: {}",
                        index, height, last_error
                    );
                }

                Err(error) => {
                    drop(guard);

                    slot.connected.store(false, Ordering::SeqCst);
                    last_error = format!("Removals request timed out: {error}");

                    eprintln!("Peer {} timed out on removals at height {}", index, height);
                }
            }
        }

        Err(io::Error::other(format!(
            "All available peers failed removals request at height {}. Tried {} peers. Last error: {}",
            height,
            attempted.len(),
            last_error
        )).into())
    }

    // Fetch one coin's puzzle solution, retrying different peers if necessary.
    async fn fetch_coin_spend(
        manager: Arc<PeerManager>,
        coin: Coin,
        height: u32,
    ) -> ClientResult<String> {
        let coin_id = coin.coin_id();
        let peer_count = manager.peers.len();

        let mut attempted = HashSet::new();
        let mut last_error = String::from("No peers available");

        for _ in 0..peer_count {
            let reservation = match manager.acquire_peer_excluding(&attempted).await {
                Ok(reservation) => reservation,
                Err(e) => {
                    last_error = e.to_string();
                    break;
                }
            };

            let index = reservation.index;
            attempted.insert(index);

            let slot = reservation.slot.clone();
            let guard = slot.peer.lock().await;

            let peer = match guard.as_ref() {
                Some(peer) => peer,
                None => {
                    slot.connected.store(false, Ordering::SeqCst);
                    last_error = "Peer connection unavailable".to_string();
                    continue;
                }
            };

            let result = timeout(
                Duration::from_secs(30),
                peer.request_puzzle_and_solution(coin_id, height),
            )
            .await;

            match result {
                Ok(Ok(Ok(response))) => {
                    manager.record_success(&slot);

                    let spend = CoinSpend {
                        coin,
                        puzzle_reveal: response.puzzle,
                        solution: response.solution,
                    };

                    let bytes = spend.to_bytes().map_err(|e| {
                        io::Error::other(format!("CoinSpend serialization failed: {e}"))
                    })?;

                    return Ok(hex::encode(bytes.as_slice()));
                }

                Ok(Ok(Err(rejection))) => {
                    last_error = format!("Puzzle solution rejected: {rejection:?}");

                    eprintln!(
                        "Peer {} rejected puzzle solution for coin {} at height {}",
                        index,
                        hex::encode(coin_id),
                        height
                    );

                    drop(guard);

                    manager.record_rejection(&slot, index, &last_error).await;
                }

                Ok(Err(error)) => {
                    drop(guard);

                    slot.connected.store(false, Ordering::SeqCst);

                    last_error = format!("Puzzle solution request failed: {error}");

                    eprintln!(
                        "Peer {} failed puzzle solution request at height {}: {}",
                        index, height, last_error
                    );
                }

                Err(error) => {
                    drop(guard);

                    slot.connected.store(false, Ordering::SeqCst);

                    last_error = format!("Puzzle solution request timed out: {error}");

                    eprintln!(
                        "Peer {} timed out fetching coin {} at height {}",
                        index,
                        hex::encode(coin_id),
                        height
                    );
                }
            }
        }

        Err(io::Error::other(format!(
            "All available peers failed puzzle solution for coin {} at height {}. Tried {} peers. Last error: {}",
            hex::encode(coin_id),
            height,
            attempted.len(),
            last_error
        )).into())
    }

    // Fetch puzzle solutions concurrently, preserving the original coin order.
    pub async fn get_block_spends(&self, header_hash: &str) -> ClientResult<Vec<String>> {
        let height = self
            .headers
            .read()
            .await
            .get(header_hash)
            .copied()
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    "Header hash not cached. Request block records first.",
                )
            })?;

        let hash_bytes = hex::decode(header_hash)?;

        let hash = Bytes32::try_from(hash_bytes.as_slice())
            .map_err(|_| io::Error::other("Invalid header hash"))?;

        // Fetch removals first.
        let removals = self.get_block_removals(height, hash).await?;

        // Preserve the original ordering of the coins.
        let coins: Vec<Coin> = removals
            .coins
            .into_iter()
            .filter_map(|(_, coin)| coin)
            .collect();

        let total = coins.len();

        if total == 0 {
            return Ok(Vec::new());
        }

        let concurrency = MAX_CONCURRENT_PUZZLE_REQUESTS
            .min(self.manager.peers.len())
            .max(1);

        let mut tasks = JoinSet::new();

        let mut spends: Vec<Option<String>> = (0..total).map(|_| None).collect();

        let mut next_coin = 0usize;

        // Start the initial batch.
        while next_coin < total && tasks.len() < concurrency {
            let index = next_coin;
            let coin = coins[index].clone();
            let manager = self.manager.clone();

            tasks.spawn(async move {
                let result = Self::fetch_coin_spend(manager, coin, height).await;

                (index, result)
            });

            next_coin += 1;
        }

        // Start another request whenever one finishes.
        while let Some(result) = tasks.join_next().await {
            let (index, spend) = result
                .map_err(|e| io::Error::other(format!("Puzzle solution task failed: {e}")))?;

            spends[index] = Some(spend?);

            if next_coin < total {
                let index = next_coin;
                let coin = coins[index].clone();
                let manager = self.manager.clone();

                tasks.spawn(async move {
                    let result = Self::fetch_coin_spend(manager, coin, height).await;

                    (index, result)
                });

                next_coin += 1;
            }
        }

        // Restore the original coin ordering.
        let spends = spends
            .into_iter()
            .map(|spend| spend.ok_or_else(|| io::Error::other("Missing puzzle solution result")))
            .collect::<Result<Vec<_>, _>>()?;

        Ok(spends)
    }

    pub async fn get_blockchain_state(&self) -> Value {
        let peak = self.peak.read().await;

        json!({
            "peak": {
                "height": peak.height,
                "weight": peak.weight.to_string(),
                "header_hash": peak.header_hash
            },
            "peers": {
                "connected": self.manager.connected_count(),
                "total": self.manager.peers.len()
            }
        })
    }

    pub async fn get_peer_status(&self) -> Value {
        let mut peers = Vec::new();

        for slot in &self.manager.peers {
            let address = *slot.address.read().await;

            peers.push(json!({
                "address": address.to_string(),
                "connected": slot.connected.load(Ordering::SeqCst),
                "busy": slot.busy.load(Ordering::SeqCst),
                "consecutive_rejections": slot.rejections.load(Ordering::SeqCst)
            }));
        }

        json!({
            "connected": self.manager.connected_count(),
            "total": self.manager.peers.len(),
            "peers": peers
        })
    }

    pub async fn get_block_records(
        self: &Arc<Self>,
        start_height: u32,
        end_height: u32,
    ) -> ClientResult<Vec<Value>> {
        if end_height <= start_height {
            return Err(io::Error::other("Invalid height range").into());
        }

        let concurrency = MAX_CONCURRENT_HEADER_REQUESTS
            .min(self.manager.peers.len())
            .max(1);

        let mut tasks = JoinSet::new();
        let mut records = Vec::new();

        let mut next_height = start_height;

        // Start the initial batch.
        while next_height < end_height && tasks.len() < concurrency {
            let chunk_start = next_height;
            let chunk_end = chunk_start
                .saturating_add(HEADER_CHUNK_SIZE)
                .min(end_height);

            let client = self.clone();

            tasks.spawn(async move {
                let result = client.get_block_records_chunk(chunk_start, chunk_end).await;

                (chunk_start, chunk_end, result)
            });

            next_height = chunk_end;
        }

        // Process completed chunks and schedule replacements.
        while let Some(result) = tasks.join_next().await {
            let (chunk_start, chunk_end, result) =
                result.map_err(|e| io::Error::other(format!("Header task failed: {e}")))?;

            match result {
                Ok(mut chunk_records) => {
                    records.append(&mut chunk_records);
                }

                Err(e) => {
                    tasks.abort_all();

                    return Err(io::Error::other(format!(
                        "Failed fetching heights {}–{}: {}",
                        chunk_start,
                        chunk_end - 1,
                        e
                    ))
                    .into());
                }
            }

            if next_height < end_height {
                let chunk_start = next_height;
                let chunk_end = chunk_start
                    .saturating_add(HEADER_CHUNK_SIZE)
                    .min(end_height);

                let client = self.clone();

                tasks.spawn(async move {
                    let result = client.get_block_records_chunk(chunk_start, chunk_end).await;

                    (chunk_start, chunk_end, result)
                });

                next_height = chunk_end;
            }
        }

        // Restore chronological order.
        records.sort_by_key(|record| record["height"].as_u64().unwrap_or(0));

        Ok(records)
    }

    async fn get_block_records_chunk(
        &self,
        start_height: u32,
        end_height: u32,
    ) -> ClientResult<Vec<Value>> {
        let headers = self.get_block_headers(start_height, end_height).await?;

        let mut records = Vec::new();
        let mut cache = self.headers.write().await;

        for header in headers.header_blocks {
            let height = header.reward_chain_block.height;

            let timestamp = header
                .foliage_transaction_block
                .as_ref()
                .map(|block| block.timestamp)
                .unwrap_or(0);

            let foliage_bytes = header
                .foliage
                .to_bytes()
                .map_err(|e| io::Error::other(format!("Foliage serialization failed: {e}")))?;

            let hash = hex::encode(Sha256::digest(&foliage_bytes));

            cache.insert(hash.clone(), height);

            records.push(json!({
                "height": height,
                "timestamp": timestamp,
                "header_hash": hash
            }));
        }

        Ok(records)
    }

    pub async fn close(&self) -> ClientResult<()> {
        for slot in &self.manager.peers {
            slot.connected.store(false, Ordering::SeqCst);

            if let Some(peer) = slot.peer.lock().await.take() {
                peer.close().await?;
            }
        }

        Ok(())
    }
}

#[derive(Clone)]
struct AppState {
    client: Arc<FullNodeRpcClient>,
}

async fn health() -> Json<Value> {
    Json(json!({
        "success": true,
        "service": "circuit-wallet-sdk-rpc"
    }))
}

async fn peer_status(State(state): State<AppState>) -> Json<Value> {
    Json(state.client.get_peer_status().await)
}

#[derive(Deserialize)]
struct BlockRange {
    start_height: u32,
    end_height: u32,
}

async fn blockchain_state(State(state): State<AppState>) -> Json<Value> {
    Json(state.client.get_blockchain_state().await)
}

async fn block_records(
    State(state): State<AppState>,
    Query(q): Query<BlockRange>,
) -> Result<Json<Value>, (StatusCode, String)> {
    if q.end_height <= q.start_height {
        return Err((StatusCode::BAD_REQUEST, "Invalid height range".into()));
    }

    let records = state
        .client
        .get_block_records(q.start_height, q.end_height)
        .await
        .map_err(|e| (StatusCode::BAD_GATEWAY, e.to_string()))?;

    Ok(Json(json!(records)))
}

#[derive(Deserialize)]
struct SpendsQuery {
    header_hash: String,
}

async fn block_spends(
    State(state): State<AppState>,
    Query(q): Query<SpendsQuery>,
) -> Result<Json<Value>, (StatusCode, String)> {
    let spends = state
        .client
        .get_block_spends(&q.header_hash)
        .await
        .map_err(|e| (StatusCode::BAD_GATEWAY, e.to_string()))?;

    Ok(Json(json!({
        "coin_spends": spends
    })))
}

#[derive(Deserialize)]
struct CoinRecordQuery {
    name: String,
}

async fn coin_record_by_name(
    State(state): State<AppState>,
    Query(q): Query<CoinRecordQuery>,
) -> Result<Json<Value>, (StatusCode, String)> {
    let record = state
        .client
        .get_coin_record_by_name(&q.name)
        .await
        .map_err(|e| (StatusCode::BAD_GATEWAY, e.to_string()))?;

    match record {
        Some(record) => Ok(Json(record)),
        None => Err((StatusCode::NOT_FOUND, "Coin not found".into())),
    }
}

fn circuit_environment(root_dir: &std::path::Path) -> Vec<(String, String)> {
    let home = std::env::var("HOME")
        .or_else(|_| std::env::var("USERPROFILE"))
        .unwrap_or_else(|_| ".".to_string());

    let db_path = std::env::var("DB_PATH").unwrap_or_else(|_| {
        format!(
            "{}/.circuit/analytics.db",
            home.trim_end_matches(['/', '\\'])
        )
    });

    let mut env = vec![
        ("DB_PATH".into(), db_path),
        ("BYC_TAIL_HASH".into(), "ae1536f56760e471ad85ead45f00d680ff9cca73b8cc3407be778f1c0c606eac".into()),
        ("CRT_TAIL_HASH".into(), "ea3ace5525d6aaf6d921b66052afc67da11c820b676de91d61ae1a766c8ce615".into()),
        ("STATUTES_LAUNCHER_ID".into(), "101d3e673757782c8f8ac1eb3d531c543df899022bf81a427db4199108d4cdb1".into()),
        ("ANNOUNCER_REGISTRY_LAUNCHER_ID".into(), "01734254bdfb1ec3abfde934bd9ea3b8b19645ee43eff9fea0b8ff51c39a8ae7".into()),
        ("GENESIS_CHALLENGE".into(), "ccd5bb71183532bff220ba46c268991a3ff07eb358e8255a65c30a2dce0e5fbb".into()),
        ("CIRCUIT_ANNOUNCER_REGISTRY_CONSTRAINTS".into(), "300000001,99".into()),
        ("CIRCUIT_APPROVED_MOD_HASHES".into(), "ffa0c092cc686dad5f31cd3c008d2daa3b1bae044bd50c1fd01ca0af96660dc8e391ffa06253104cf7de1bcbbd34cd10897794737db32fcf9d57bfa9bec13c741fb4c8d2ffa081e0cc376e53e97da0ee154992a3554aa679b8818c88dc54b1fb4c2463c0c786ffa02a3922ea385178c37687a958ab9b51d698888ba6bd8782e7b6c97a771b130aa3ffa0faa2ed871f9b4f5f679cf7d4d306d8b13c9ecceb46c7b1d4f9dd8d3e86c0fc7280".into()),
    ];

    // Preserve optional Chia configuration if supplied by the user.
    for key in ["CHIA_ROOT", "CHIA_NODES"] {
        if let Ok(value) = std::env::var(key) {
            env.push((key.to_string(), value));
        }
    }

    // Preserve an explicitly supplied DB_PATH.
    // Otherwise use the default database location.

    let _ = root_dir;

    env
}

#[tokio::main]
async fn main() -> ClientResult<()> {
    use std::path::Path;
    use std::process::Stdio;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::net::TcpStream;
    use tokio::process::Command;
    use tokio::time::sleep;

    println!("Starting CircuitDAO Wallet SDK RPC...");

    // ---------------------------------------------------------
    // Find repository root (one directory above node/)
    // ---------------------------------------------------------

    let root_dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("Could not find repository root")
        .canonicalize()?;

    println!("Repository: {}", root_dir.display());

    let circuit_env = circuit_environment(&root_dir);

    unsafe {
        for (key, value) in &circuit_env {
            std::env::set_var(key, value);
        }
    }

    println!("Circuit Analytics environment configured.");

    // ---------------------------------------------------------
    // Locate Python virtual environment
    // Linux/macOS: ./bin/python
    // Windows:     ./Scripts/python.exe
    // ---------------------------------------------------------

    let venv_python = if cfg!(windows) {
        root_dir.join(".venv/Scripts").join("python.exe")
    } else {
        root_dir.join(".venv/bin").join("python")
    };

    let scanner = if cfg!(windows) {
        root_dir.join(".venv/Scripts").join("circuit-scan.exe")
    } else {
        root_dir.join(".venv/bin").join("circuit-scan")
    };

    // ---------------------------------------------------------
    // Create Python virtual environment if missing
    // ---------------------------------------------------------

    if !venv_python.exists() {
        println!("Python environment not found. Creating it...");

        let python = if cfg!(windows) { "python" } else { "python3" };

        let status = Command::new(python)
            .args(["-m", "venv", ".venv"])
            .current_dir(&root_dir)
            .status()
            .await?;

        if !status.success() {
            return Err(
                std::io::Error::other("Failed to create Python virtual environment").into(),
            );
        }

        println!("Python environment created.");
    }

    // ---------------------------------------------------------
    // Install Circuit Analytics and dependencies
    // ---------------------------------------------------------

    println!("Checking Circuit Analytics dependencies...");

    let status = Command::new(&venv_python)
        .args(["-m", "pip", "install", "-e", "."])
        .current_dir(&root_dir)
        .output()
        .await?;

    if !status.status.success() {
        return Err(
            std::io::Error::other("Failed to install Circuit Analytics dependencies").into(),
        );
    }

    if !scanner.exists() {
        return Err(std::io::Error::other("circuit-scan executable was not installed").into());
    }

    println!("Circuit Analytics is ready.");

    // ---------------------------------------------------------
    // Connect to Chia peers
    // ---------------------------------------------------------

    let client = FullNodeRpcClient::connect("wallet.crt", "wallet.key").await?;

    let state = AppState {
        client: Arc::new(client),
    };

    // ---------------------------------------------------------
    // Build RPC server
    // ---------------------------------------------------------

    let app = Router::new()
        .route("/health", get(health))
        .route("/peer_status", get(peer_status))
        .route("/get_blockchain_state", get(blockchain_state))
        .route("/get_block_records", get(block_records))
        .route("/get_block_spends", get(block_spends))
        .route("/get_coin_record_by_name", get(coin_record_by_name))
        .with_state(state);

    let address = "127.0.0.1:8090";

    let listener = tokio::net::TcpListener::bind(address).await?;

    println!("Starting RPC server on http://{address}");

    // ---------------------------------------------------------
    // Start RPC server in background
    // ---------------------------------------------------------

    let rpc_task = tokio::spawn(async move { axum::serve(listener, app).await });

    // ---------------------------------------------------------
    // Wait until RPC server is accepting connections
    // ---------------------------------------------------------

    println!("Waiting for RPC server to become ready...");

    loop {
        match TcpStream::connect(address).await {
            Ok(_) => {
                println!("RPC server is accepting connections.");
                break;
            }
            Err(_) => {
                if rpc_task.is_finished() {
                    return Err(
                        std::io::Error::other("RPC server exited before becoming ready").into(),
                    );
                }

                sleep(Duration::from_millis(250)).await;
            }
        }
    }

    // ---------------------------------------------------------
    // Scanner supervisor
    // ---------------------------------------------------------

    let scan_root = root_dir.clone();
    let scan_executable = scanner.clone();
    let scan_env = circuit_env.clone();
    let scan_task = tokio::spawn(async move {
        loop {
            println!("Starting circuit-scan run...");

            let result = Command::new(&scan_executable)
                .args(["run", "--rust", "http://127.0.0.1:8090"])
                .current_dir(&scan_root)
                .envs(scan_env.iter().cloned())
                .stdout(Stdio::inherit())
                .stderr(Stdio::inherit())
                .stdin(Stdio::null())
                .kill_on_drop(true)
                .status()
                .await;

            let delay = match result {
                Ok(status) if status.success() => {
                    eprintln!("Scanner completed successfully.");
                    600
                }
                Ok(status) => {
                    eprintln!("Scanner exited with error: {status}");
                    5
                }
                Err(e) => {
                    eprintln!("Failed to start circuit-scan run: {e}");
                    5
                }
            };

            eprintln!("Restarting circuit-scan run in {delay} seconds...");
            sleep(Duration::from_secs(delay)).await;
        }
    });

    // ---------------------------------------------------------
    // API server supervisor
    // ---------------------------------------------------------

    let serve_root = root_dir.clone();
    let serve_executable = scanner.clone();
    let scan_env = circuit_env.clone();

    let serve_task = tokio::spawn(async move {
        loop {
            println!("Starting circuit-scan serve...");

            let result = Command::new(&serve_executable)
                .args(["serve", "--host", "127.0.0.1", "--port", "8080"])
                .current_dir(&serve_root)
                .envs(scan_env.iter().cloned())
                .stdout(Stdio::inherit())
                .stderr(Stdio::inherit())
                .stdin(Stdio::null())
                .kill_on_drop(true)
                .status()
                .await;

            match result {
                Ok(status) => {
                    eprintln!("circuit-scan serve exited: {status}");
                }
                Err(e) => {
                    eprintln!("Failed to start circuit-scan serve: {e}");
                }
            }

            eprintln!("Restarting circuit-scan serve in 5 seconds...");
            sleep(Duration::from_secs(5)).await;
        }
    });

    println!("Started scanner and API supervisors.");

    // ---------------------------------------------------------
    // Monitor RPC server
    // If it exits, stop both supervised processes.
    // ---------------------------------------------------------

    let rpc_result = rpc_task.await;

    scan_task.abort();
    serve_task.abort();

    println!("RPC server stopped. Shutting down background tasks.");

    rpc_result.map_err(|e| std::io::Error::other(e))??;

    Ok(())
}
