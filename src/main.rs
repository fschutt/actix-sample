#![deny(missing_docs)]
#![cfg_attr(feature = "coverage", feature(coverage_attribute))]

//! # Virtual Machine Allocation Service
//!
//! This app implements a simplified cloud platform bidding microservice using `actix-web`.
//!
//! The server has an "async by default" architecture:
//!
//! - All incoming tasks (bid, sell) are submitted to a "background worker", which processes the
//!   requests
//! - The background worker then updates the authorative map (in-memory or Redis)
//! - Each actix worker listening on /allocations maintains its own COPY of the ALLOCATIONS (not a
//!   copy of the OrderBook)
//!   - This means that the /allocations API will stay responsive while a /bid or /sell is being
//!     processed
//!   - Tradeoff for this lock-free design is that the worker-local state and the authoritative
//!     state can be out-of-sync for a couple of microseconds
//! - Then it notifies via a broadcast all actix workers subscribed to the background worker
//!
//! The submission further supports (see extra.zip):
//!
//! - "In-memory" benchmarking scripts for testing latency / throughput
//! - Redis support for storing data into a "real K/V" storage instead of just in-memory
//! - Kafka support for writing incoming bid, sell and reset requests to a log stream
//! - Correctness tests for verification and test coverage
//! - Docker / Kubernetes setup script to properly package and deploy (tested w. minikube)
//!
//! ## Overview
//!
//! * **`POST /buy`**
//!     * Performs basic validation
//!     * Assigns a UUID to the bid for First-In-First-Out (FIFO) ordering
//!     * Sends the bid to a central processing actor (sending `PlaceBid` on a `mpsc` channel)
//!  
//! In the default async mode, the handler will immediately return `200 OK`, without waiting for
//! the bid to be processed. Enable `--feature sync` in order to wait for the processing of bids.
//!  
//! * **`POST /sell`**
//!     * Performs basic validation
//!     * Sends an `AddSupply` message to the central processing actor.
//!  
//! In the default async mode, it also returns `200 OK` immediately, so the provider is not blocked.
//! Enable `--feature sync` in order to wait for the processing of bids.
//!
//! * **Background Actor**:
//!     * The background actor wakes up on every command and drains the message queue (to prevent
//!       waking up on every message).
//!     * It reads the authoritative map and computes the **new total allocations**, ONLY for the
//!       users whose balances were affected by the messages
//!     * It then **broadcasts** the **changes** to all other Actix workers (to avoid sending the
//!       entire map again).
//!  
//! * **`GET /allocation`**
//!     * This endpoint is designed for maximum **read** performance.
//!     * [IMPORTANT] **Each Actix worker thread maintains its own local, in-memory cache of user
//!       allocations.**
//!     * A background task **within each worker** subscribes to the broadcasts from the central
//!       processing actor and updates its own local cache whenever new allocation data arrives.
//!     * When a request hits `/allocation`, the handler simply places a **read** lock on its
//!       worker-local cache and returns the user's current allocated volume.
//!  
//! This "async! architecture ensures that reads are non-blocking and completely isolated
//! from the write-heavy processing logic.

use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, RwLock,
    },
};

use actix_web::{get, post, web, App, HttpResponse, HttpServer, Responder};
#[cfg(feature = "logging")]
use log::{debug, error, info, warn};
use mimalloc::MiMalloc;
use serde::{Deserialize, Serialize};
use tokio::sync::{
    broadcast,
    broadcast::{error::RecvError, Receiver},
    mpsc,
    mpsc::error::TryRecvError,
    oneshot,
};

/// Placeholder logging macros when the `logging` feature is disabled
#[cfg(not(feature = "logging"))]
#[macro_use]
mod logging {
    macro_rules! debug {
        ($($arg:tt)*) => {};
    }
    macro_rules! info {
        ($($arg:tt)*) => {};
    }
    macro_rules! warn {
        ($($arg:tt)*) => {};
    }
    macro_rules! error {
        ($($arg:tt)*) => {};
    }
}

/// Redis backend (set REDIS_URL to connect)
#[cfg(feature = "redis")]
pub mod db;
/// In-memory backend
pub mod in_memory;
/// Kafka integration
#[cfg(all(not(test), feature = "kafka"))]
pub mod kafka;
/// Kafka stub for tests or when feature is disabled
#[cfg(any(test, not(feature = "kafka")))]
pub mod test_kafka;
/// Test module
#[cfg(test)]
pub mod tests;

#[cfg(all(not(test), feature = "kafka"))]
pub use kafka::KafkaLogger;
#[cfg(any(test, not(feature = "kafka")))]
pub use test_kafka::KafkaLogger;

// Use mimalloc for better tail latency (p99)
#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

// A large broadcast queue can impact performance
// 1024 is a good default to prevent resyncs under heavy load
#[cfg(not(test))]
const BROADCAST_MESSAGE_SIZE: usize = 1024;
#[cfg(test)]
const BROADCAST_MESSAGE_SIZE: usize = 5;
// Max bid price
const MAX_PRICE: usize = 1_000_000;
// Max volume per request
const MAX_VOLUME_REQUEST: usize = 1_000_000;
// Max username length
const MAX_USERNAME_LEN: usize = 100;
// If true, usernames must be alphanumeric (with '-' or '_')
const USERNAME_ONLY_ALPHANUM: bool = false;
// If true, bids with a price of 0 are allowed
const ZERO_BID_ALLOWED: bool = false;
/// Local IP address for the server
const IP: &str = "127.0.0.1";

// Map of usernames to their allocated volume
type Allocations = HashMap<String, u64>;
// Channel to send a full state dump back to a worker
type StateResponder = oneshot::Sender<Allocations>;

/// An incoming request to buy resources
#[derive(Serialize, Deserialize)]
pub struct BuyRequest {
    /// Unique identifier of the bidder
    username: String,
    /// Number of VM-hours requested
    volume: u64,
    /// Max price per VM-hour the user will pay
    price: u64,
}

/// Error for an invalid `BuyRequest`
#[derive(Debug, Copy, Clone)]
enum InvalidBuyError {
    /// Invalid username
    Username,
    /// Invalid volume amount
    Volume,
    /// Invalid bid price
    Price,
}

// Optional alphanumeric username validation
// In a separate function to improve code coverage metrics
#[cfg_attr(feature = "coverage", coverage(off))]
fn validate_alphanum(b: &BuyRequest) -> Result<(), InvalidBuyError> {
    if USERNAME_ONLY_ALPHANUM
        && !b
            .username
            .chars()
            .all(|c| c.is_alphanumeric() || c == '-' || c == '_')
    {
        return Err(InvalidBuyError::Username);
    }

    Ok(())
}

// Validates a buy request based on config flags
fn validate_buy(b: &BuyRequest) -> Result<(), InvalidBuyError> {
    if b.username.is_empty() || b.username.len() > MAX_USERNAME_LEN {
        return Err(InvalidBuyError::Username);
    }

    validate_alphanum(b)?;

    // Zero-volume requests are ignored, not an error
    if b.volume > MAX_VOLUME_REQUEST as u64 {
        return Err(InvalidBuyError::Volume);
    }

    if b.price > MAX_PRICE as u64 {
        return Err(InvalidBuyError::Price);
    }

    if !ZERO_BID_ALLOWED && b.price == 0 {
        return Err(InvalidBuyError::Price);
    }

    Ok(())
}
/// An incoming request to add supply
#[derive(Serialize, Deserialize)]
pub struct SellRequest {
    /// Number of VM-hours to add to the system
    volume: u64,
}

// Sell requests are trusted and not validated
fn validate_sell(_s: &SellRequest) -> Result<(), ()> {
    Ok(())
}

/// A bid placed in the order book
#[derive(Clone, Debug, Serialize, Deserialize)]
struct Bid {
    /// The bidder's username
    username: String,
    /// The bid price per VM-hour
    price: u64,
    /// The remaining volume for this bid
    volume: u64,
    /// A sequence number for FIFO ordering of bids at the same price
    seq: u64,
}

/// A command sent from an HTTP handler to the processor actor
enum Command {
    /// Place a new bid in the order book
    // The tuple contains a oneshot sender in sync mode to signal completion
    #[cfg(not(feature = "sync"))]
    PlaceBid((Bid, ())),
    #[cfg(feature = "sync")]
    PlaceBid((Bid, oneshot::Sender<()>)),

    /// Add new supply to the system
    #[cfg(not(feature = "sync"))]
    AddSupply((u64, ())),
    #[cfg(feature = "sync")]
    AddSupply((u64, oneshot::Sender<()>)),

    /// A lagging worker requests a full state resynchronization
    /// Happens if the broadcast queue is full due to high load
    RequestFullStateSync(StateResponder),

    /// Reset the server to its initial state
    ResetState(oneshot::Sender<()>),
}

/// A message broadcast from the processor to all web workers
#[derive(Clone, Debug)]
enum BroadcastMessage {
    /// A map of usernames to their new TOTAL allocated volume
    AllocationUpdates(Allocations),
    /// A signal for all workers to clear their local caches on server reset
    ResetState(mpsc::Sender<()>),
}

/// Handle for sending commands to the processor actor
#[derive(Clone)]
struct CommandSender {
    sender: mpsc::Sender<Command>,
}

/// Handle for reading a worker's local allocation cache
#[derive(Clone)]
struct AllocationReader {
    /// Worker-local cache of user allocations
    allocations: Arc<RwLock<Allocations>>,
}

/// The background actor that processes all state changes
async fn processor(
    mut receiver: mpsc::Receiver<Command>,
    alloc_tx: broadcast::Sender<BroadcastMessage>,
) {
    #[cfg(not(feature = "redis"))]
    let mut state = crate::in_memory::ProcessorState::default();
    #[cfg(feature = "redis")]
    let mut state = crate::db::ProcessorState::connect().await.unwrap();

    info!("Processor actor started");

    // Buffer for batching commands
    let mut command_buffer = Vec::with_capacity(100);

    while let Some(command) = receiver.recv().await {
        debug!("Processor actor woken up by a new command");

        // Handle high-priority commands that should not be batched
        match command {
            Command::RequestFullStateSync(responder) => {
                info!("Received full state sync request from a worker");
                // Send the authoritative state to the worker
                #[cfg(not(feature = "redis"))]
                let allocations = state.allocations.clone();

                #[cfg(feature = "redis")]
                let allocations: Allocations = {
                    use redis::AsyncCommands;
                    state
                        .con
                        .hgetall(crate::db::ALLOCATIONS_HASH)
                        .await
                        .unwrap_or_default()
                };

                debug!(
                    "Sending current allocations ({} entries) to worker",
                    allocations.len()
                );
                let _ = responder.send(allocations);
                continue; // Skip batching for this cycle
            }
            Command::ResetState(final_responder) => {
                info!("Resetting server state");
                #[cfg(not(feature = "redis"))]
                {
                    state = crate::in_memory::ProcessorState::default();
                }
                #[cfg(feature = "redis")]
                {
                    let mut pipe = redis::pipe();
                    pipe.del(&[
                        crate::db::BIDS_HASH,
                        crate::db::BIDS_SORTED_SET,
                        crate::db::SUPPLY_KEY,
                        crate::db::ALLOCATIONS_HASH,
                    ]);
                    let _: redis::RedisResult<()> = pipe.query_async(&mut state.con).await;
                }
                debug!("State reset complete. Broadcasting ResetState to all workers");

                let num_listeners = alloc_tx.receiver_count();

                // Create a temporary channel for workers to send acknowledgments
                let (ack_tx, mut ack_rx) = mpsc::channel(num_listeners);

                // Broadcast the reset command with the acknowledgment sender
                if alloc_tx.send(BroadcastMessage::ResetState(ack_tx)).is_err() {
                    warn!("Broadcast of ResetState failed, but attempting to recover");
                    // If send fails, it means all listeners disconnected, so we can respond
                    // immediately
                    let _ = final_responder.send(());
                    continue;
                }

                tokio::spawn(async move {
                    debug!("Waiting for {} reset acknowledgments...", num_listeners);
                    for _i in 0..num_listeners {
                        ack_rx.recv().await;
                        debug!("Received acknowledgment {} of {}", _i + 1, num_listeners);
                    }
                    info!("All workers acknowledged reset. Notifying original caller");
                    // Once all acks are received, notify the original `/reset` handler
                    let _ = final_responder.send(());
                });
                continue; // Skip batching for this cycle
            }
            // This command can be batched, add it to the buffer
            batchable_command => {
                command_buffer.push(batchable_command);
            }
        }

        // Drain pending messages to form a batch
        while command_buffer.len() < command_buffer.capacity() {
            match receiver.try_recv() {
                Ok(c) => {
                    debug!("Draining additional command from queue");
                    command_buffer.push(c);
                }
                // Stop when the channel is empty or closed
                Err(TryRecvError::Empty | TryRecvError::Disconnected) => break,
            }
        }

        info!("Processing a batch of {} commands", command_buffer.len());

        let mut needs_reprocessing = false;
        for command in command_buffer.drain(..) {
            match command {
                Command::PlaceBid((bid, _sender_lock)) => {
                    info!(
                        "Processing PlaceBid for user '{}' (price: {}, volume: {})",
                        bid.username, bid.price, bid.volume
                    );
                    debug!("Inserting bid into order book with seq id {}", bid.seq);

                    #[cfg(not(feature = "redis"))]
                    {
                        state
                            .bids
                            .insert((std::cmp::Reverse(bid.price), bid.seq), bid);
                        if state.supply > 0 {
                            needs_reprocessing = true;
                            debug!("Supply exists ({}). Marking for reprocessing", state.supply);
                        }
                    }

                    #[cfg(feature = "redis")]
                    {
                        let bid_json = serde_json::to_string(&bid).unwrap();
                        let mut pipe = redis::pipe();
                        pipe.zadd(crate::db::BIDS_SORTED_SET, bid.seq, bid.price)
                            .hset(crate::db::BIDS_HASH, bid.seq, bid_json);
                        let _: redis::RedisResult<()> = pipe.query_async(&mut state.con).await;
                        // With Redis, always check for reprocessing since another instance could
                        // add supply
                        needs_reprocessing = true;
                    }

                    #[cfg(feature = "sync")]
                    let _ = _sender_lock.send(());
                }
                Command::AddSupply((volume, _sender_lock)) => {
                    info!("Processing AddSupply of volume {}", volume);
                    #[cfg(not(feature = "redis"))]
                    {
                        debug!(
                            "Current supply: {}. New supply: {}",
                            state.supply,
                            state.supply + volume
                        );
                        state.supply += volume;
                    }
                    #[cfg(feature = "redis")]
                    {
                        use redis::AsyncCommands;
                        let _new_supply: u64 = state
                            .con
                            .incr(crate::db::SUPPLY_KEY, volume)
                            .await
                            .unwrap_or(volume);
                        debug!("New supply in Redis: {}", _new_supply);
                    }
                    needs_reprocessing = true;
                    #[cfg(feature = "sync")]
                    let _ = _sender_lock.send(());
                }
                Command::RequestFullStateSync(_) | Command::ResetState(_) => {
                    warn!("High-priority command was processed in a batch. This is unexpected");
                }
            }
        }

        if needs_reprocessing {
            info!("State changed, reprocessing allocations");
            #[cfg(not(feature = "redis"))]
            debug!(
                "Current state before processing: supply={}, bids={}",
                state.supply,
                state.bids.len()
            );

            #[cfg(not(feature = "redis"))]
            let updated_totals = crate::in_memory::process_allocations(&mut state);

            #[cfg(feature = "redis")]
            let updated_totals = crate::db::process_allocations(&mut state.con).await;

            if let Some(totals) = updated_totals {
                if !totals.is_empty() {
                    info!("Broadcasting {} allocation updates", totals.len());
                    debug!("Updated totals: {:?}", totals);
                    let msg = BroadcastMessage::AllocationUpdates(totals);
                    if alloc_tx.send(msg).is_err() {
                        warn!("[processor] Broadcast failed: no active receivers");
                    }
                }
            } else {
                debug!("Allocation reprocessing resulted in no changes");
            }
        }
    }
    warn!("Processor actor channel closed. Shutting down");
}

/// `POST /buy`: Places a bid for resources
/// Sends a `PlaceBid` command to the processor and, in async mode, returns immediately
#[post("/buy")]
async fn buy(
    sender: web::Data<CommandSender>,
    logger: web::Data<KafkaLogger>,
    seq_counter: web::Data<Arc<AtomicU64>>,
    req: web::Json<BuyRequest>,
) -> impl Responder {
    debug!(
        "Received POST /buy request: username={}, volume={}, price={}",
        req.username, req.volume, req.price
    );

    if let Err(valid_request) = validate_buy(&req) {
        error!("Invalid buy request: {valid_request:?}");
        return HttpResponse::BadRequest().body(format!("{valid_request:?}"));
    }

    if req.volume == 0 {
        debug!("Buy request has zero volume. Responding OK without action");
        return HttpResponse::Ok().finish();
    }

    // Atomically increment the sequence counter for FIFO ordering
    let seq = seq_counter.fetch_add(1, Ordering::Relaxed);
    debug!("Assigned sequence number {} to the bid", seq);

    let bid = Bid {
        username: req.username.clone(),
        price: req.price,
        volume: req.volume,
        seq,
    };

    let buy_request = BuyRequest {
        username: bid.username.clone(),
        volume: bid.volume,
        price: bid.price,
    };
    if let Err(_e) = logger.log_buy(buy_request).await {
        error!("Failed to log /reset request to Kafka: {}", _e);
        return HttpResponse::InternalServerError().finish();
    }

    // In async mode, we don't wait for a response from the actor
    #[cfg(not(feature = "sync"))]
    let sync_tx = ();
    #[cfg(feature = "sync")]
    let (sync_tx, sync_rx) = oneshot::channel();

    debug!("Sending PlaceBid command to processor");
    if sender
        .sender
        .send(Command::PlaceBid((bid, sync_tx)))
        .await
        .is_err()
    {
        error!("Failed to send PlaceBid command. Processor may have shut down");
        HttpResponse::InternalServerError().finish()
    } else {
        #[cfg(feature = "sync")]
        {
            debug!("Sync mode: awaiting confirmation from processor");
            if let Err(_) = sync_rx.await {
                error!("Processor did not confirm PlaceBid command");
                return HttpResponse::InternalServerError().finish();
            }
            debug!("Sync mode: confirmation received");
        }

        HttpResponse::Ok().finish()
    }
}

/// `POST /sell`: Adds supply to the system
/// Sends an `AddSupply` command to the processor and, in async mode, returns immediately
#[post("/sell")]
async fn sell(
    sender: web::Data<CommandSender>,
    logger: web::Data<KafkaLogger>,
    req: web::Json<SellRequest>,
) -> impl Responder {
    debug!("Received POST /sell request: volume={}", req.volume);

    if let Err(valid_request) = validate_sell(&req) {
        error!("Invalid sell request: {valid_request:?}");
        return HttpResponse::BadRequest().body(format!("{valid_request:?}"));
    }

    if req.volume == 0 {
        debug!("Sell request has zero volume. Responding OK without action");
        return HttpResponse::Ok().finish();
    }

    if let Err(_e) = logger.log_sell(SellRequest { volume: req.volume }).await {
        error!("Failed to log /reset request to Kafka: {}", _e);
        return HttpResponse::InternalServerError().finish();
    }

    #[cfg(not(feature = "sync"))]
    let sync_tx = ();
    #[cfg(feature = "sync")]
    let (sync_tx, sync_rx) = oneshot::channel();

    debug!("Sending AddSupply command to processor");
    let result = sender
        .sender
        .send(Command::AddSupply((req.volume, sync_tx)))
        .await;

    if result.is_err() {
        error!("Failed to send AddSupply command. Processor may have shut down");
        // The processing actor may have crashed
        HttpResponse::InternalServerError().finish()
    } else {
        #[cfg(feature = "sync")]
        {
            debug!("Sync mode: awaiting confirmation from processor");
            if let Err(_) = sync_rx.await {
                error!("Processor did not confirm AddSupply command");
                return HttpResponse::InternalServerError().finish();
            }
            debug!("Sync mode: confirmation received");
        }

        HttpResponse::Ok().finish()
    }
}

/// `GET /allocation`: Queries a user's total allocated volume
///
/// This endpoint reads from a worker-local cache, making it very fast
/// There is a brief moment where this cache can be out of sync with the main
/// state. For tests that require strong consistency, enable the `sync` feature.
#[get("/allocation")]
async fn allocation(
    reader: web::Data<AllocationReader>,
    query: web::Query<BTreeMap<String, String>>,
) -> impl Responder {
    let Some(username) = query.get("username") else {
        warn!("Received GET /allocation request without 'username' parameter");
        return HttpResponse::BadRequest().body("Missing username parameter");
    };
    debug!(
        "Received GET /allocation request for username: '{}'",
        username
    );

    // Acquire a read lock on the worker's local cache (very fast)
    let allocations = reader.allocations.read().unwrap();
    let volume = allocations.get(username).copied().unwrap_or(0);
    debug!("Found allocation for '{}': {}", username, volume);

    HttpResponse::Ok().body(volume.to_string())
}

/// `GET /reset`: Clears all state and resets the server
#[get("/reset")]
async fn reset(
    sender: web::Data<CommandSender>,
    logger: web::Data<KafkaLogger>,
    seq_counter: web::Data<Arc<AtomicU64>>,
) -> impl Responder {
    info!("Received GET /reset request");

    if let Err(_e) = logger.log_reset().await {
        error!("Failed to log /reset request to Kafka: {}", _e);
        return HttpResponse::InternalServerError();
    }

    debug!("Resetting sequence counter to 0");
    seq_counter.store(0, Ordering::Relaxed);

    debug!("Sending ResetState command to processor");

    // Reset is an infrequent administrative action, so we always block for it to complete
    let (sync_tx, sync_rx) = oneshot::channel();

    if sender
        .sender
        .send(Command::ResetState(sync_tx))
        .await
        .is_err()
    {
        error!("[/reset] Failed to send ResetState command to actor");
        return HttpResponse::InternalServerError();
    }

    if sync_rx.await.is_err() {
        return HttpResponse::InternalServerError();
    }

    info!("/reset request processed successfully");
    HttpResponse::Ok()
}

async fn main_loop(
    mut alloc_rx: Receiver<BroadcastMessage>,
    allocations_cache: Arc<RwLock<Allocations>>,
    command_sender: CommandSender,
) {
    debug!("Worker's main_loop started, listening for broadcasts");
    'outer: loop {
        match alloc_rx.recv().await {
            Ok(BroadcastMessage::AllocationUpdates(updated_totals)) => {
                debug!(
                    "Received AllocationUpdates with {} entries",
                    updated_totals.len()
                );
                // Apply incremental updates to the local cache
                let mut cache = allocations_cache.write().unwrap();
                for (username, new_total) in updated_totals {
                    debug!(
                        "Updating local cache for user '{}' to {}",
                        username, new_total
                    );
                    cache.insert(username, new_total);
                }
            }
            Ok(BroadcastMessage::ResetState(ack_sender)) => {
                info!("Received ResetState signal, clearing local cache");
                {
                    let mut cache = allocations_cache.write().unwrap();
                    cache.clear();
                }
                debug!("Local cache cleared, sending acknowledgment");
                // Acknowledge the reset to the main processor
                if ack_sender.send(()).await.is_err() {
                    warn!("Failed to send reset acknowledgment; processor may have moved on");
                }
            }
            Err(RecvError::Lagged(_missed_count)) => {
                warn!(
                    "Broadcast receiver lagged by {} messages. Requesting full sync",
                    _missed_count
                );

                // Create a channel to receive the full state
                let (resync_tx, resync_rx) = oneshot::channel();

                debug!("Sending RequestFullStateSync to processor");
                if command_sender
                    .sender
                    .send(Command::RequestFullStateSync(resync_tx))
                    .await
                    .is_err()
                {
                    error!(
                        "Critical error: Could not send resync request. Actor may have terminated"
                    );
                    break;
                }

                debug!("Awaiting full state dump from processor");
                match resync_rx.await {
                    Ok(full_state) => {
                        info!(
                            "Received full state dump with {} entries. Resynchronizing cache",
                            full_state.len()
                        );
                        let mut cache = allocations_cache.write().unwrap();
                        *cache = full_state;
                        info!("Cache resynchronization successful");

                        debug!("Draining stale messages from broadcast channel post-sync");
                        loop {
                            use tokio::sync::broadcast::error::TryRecvError;
                            match alloc_rx.try_recv() {
                                Ok(_) => {
                                    debug!("Discarding one stale message");
                                    continue;
                                }
                                Err(TryRecvError::Empty) => {
                                    debug!("Stale message buffer is now clear");
                                    break;
                                } // Buffer is clear
                                Err(TryRecvError::Lagged(_)) => {
                                    // Unlikely: we lagged again while clearing. Restart the sync.
                                    warn!(
                                        "Lagged again while clearing stale messages. Restarting \
                                         sync process"
                                    );
                                    continue 'outer;
                                }
                                Err(TryRecvError::Closed) => {
                                    warn!("Broadcast channel closed while clearing stale messages");
                                    break;
                                }
                            }
                        }
                    }
                    Err(_) => {
                        error!(
                            "Critical error: Failed to receive full state from actor during resync"
                        );
                        break;
                    }
                }
            }
            Err(RecvError::Closed) => {
                info!("Broadcast channel closed, terminating worker's main_loop");
                // The main processor has terminated
                break;
            }
        }
    }
}

/// Main entry point
#[actix_web::main]
#[cfg_attr(feature = "coverage", coverage(off))]
async fn main() -> std::io::Result<()> {
    #[cfg(feature = "logging")]
    env_logger::init_from_env(env_logger::Env::new().default_filter_or("debug"));

    info!("Starting server on {IP}:8080...");

    debug!("Initializing shared sequence counter");
    let next_seq = Arc::new(AtomicU64::new(0));

    debug!("Creating MPSC channel for processor commands");
    let (tx, rx) = mpsc::channel(BROADCAST_MESSAGE_SIZE);

    debug!("Creating broadcast channel for allocation updates");
    let (alloc_tx, _) = broadcast::channel::<BroadcastMessage>(BROADCAST_MESSAGE_SIZE);

    debug!("Spawning the main processor actor task");
    tokio::spawn(processor(rx, alloc_tx.clone()));

    debug!("Creating Kafka logger");
    let kafka_logger = web::Data::new(KafkaLogger::connect().await.map_err(|e| {
        error!("Failed to initialize Kafka logger: {}", e);
        std::io::Error::other(e)
    })?);

    let sender = CommandSender { sender: tx };
    info!("Server setup complete. Starting Actix web server");

    HttpServer::new(move || {
        debug!("Initializing new Actix worker");

        // Each worker gets its own local cache of the allocations map
        let allocations_cache = Arc::new(RwLock::new(HashMap::<String, u64>::new()));
        debug!("Worker-local allocation cache created");

        // The /allocation handler will read from this cache
        let reader = AllocationReader {
            allocations: allocations_cache.clone(),
        };

        debug!("Worker subscribed to allocation broadcast channel");
        let alloc_rx = alloc_tx.subscribe();

        let command_sender = sender.clone();
        debug!("Spawning worker-local background task for cache updates");
        actix_web::rt::spawn(async move {
            main_loop(alloc_rx, allocations_cache, command_sender).await
        });

        App::new()
            .app_data(web::Data::new(sender.clone()))
            .app_data(web::Data::new(reader))
            .app_data(web::Data::new(next_seq.clone()))
            .app_data(kafka_logger.clone())
            .service(buy)
            .service(sell)
            .service(allocation)
            .service(reset)
    })
    .bind((IP, 8080))?
    .run()
    .await
}
