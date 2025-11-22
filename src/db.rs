#![cfg(feature = "redis")]
//! Redis integration for persistent storage.
//!
//! - Install Redis via: `docker run --name my-redis -p 6379:6379 -d redis`
//! - Run / Inspect via: `docker exec -it my-redis redis-cli`

use std::{collections::HashMap, env};

#[cfg(feature = "logging")]
use log::{info, warn};
use redis::{AsyncCommands, Client, RedisResult};
use tokio::time::{sleep, Duration};

use crate::Bid;

/// Redis key for the sorted set that stores bid prices and sequence numbers
///
/// - **Score**: The bid price, used for sorting bids from highest to lowest
/// - **Member**: The unique sequence number (`Bid.seq`) of the bid
pub const BIDS_SORTED_SET: &str = "vms:bids";

/// Redis key for the hash that stores the actual bid data
///
/// - **Field**: The unique sequence number (`Bid.seq`) of the bid
/// - **Value**: The serialized JSON representation of the `Bid` struct
pub const BIDS_HASH: &str = "vms:bids_data";

/// Redis key for a simple string value holding the total available supply of VM-hours
pub const SUPPLY_KEY: &str = "vms:supply";

/// Redis key for the hash that maps usernames to their total allocated VM-hours
///
/// - **Field**: The username (`String`).
/// - **Value**: The total allocated volume (`u64`).
pub const ALLOCATIONS_HASH: &str = "vms:allocations";

/// Represents the state of the processing actor when using Redis for persistence
pub struct ProcessorState {
    /// Async connection manager for sending commands to Redis
    pub con: redis::aio::ConnectionManager,
}

impl ProcessorState {
    /// Connects to a Redis URL (via env var) or 127.0.0.1 by default
    pub async fn connect() -> Result<Self, String> {
        let redis_url = env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1/".to_string());

        let mut attempts = 0;
        let max_attempts = 50;
        let mut delay = Duration::from_secs(1);

        // Note: when the k8s pod is deployed, the code should be resilient
        // and wait for Redis to come online
        loop {
            attempts += 1;
            match connect(&redis_url).await {
                Ok(con) => {
                    info!("Successfully connected to Redis at {}", redis_url);
                    return Ok(Self { con });
                }
                Err(e) => {
                    if attempts >= max_attempts {
                        return Err(format!(
                            "failed to connect to Redis after {} attempts, URL = {}, last error: \
                             {}",
                            max_attempts, redis_url, e
                        ));
                    }
                    warn!(
                        "Failed to connect to Redis (attempt {}/{}), retrying in {:?}... Error: {}",
                        attempts, max_attempts, delay, e
                    );
                    sleep(delay).await;
                    delay = (delay * 2).min(Duration::from_secs(10));
                }
            }
        }
    }
}

/// Establishes an asynchronous connection to Redis
async fn connect(redis_url: &str) -> RedisResult<redis::aio::ConnectionManager> {
    let client = Client::open(redis_url)?;
    client.get_connection_manager().await
}

/// Processes available supply from Redis and allocates to bids stored in Redis.
pub async fn process_allocations(
    con: &mut redis::aio::ConnectionManager,
) -> Option<HashMap<String, u64>> {
    let mut supply: u64 = con.get(SUPPLY_KEY).await.unwrap_or(0);
    if supply == 0 {
        return None;
    }

    // Fetch all bid sequence numbers, ordered by price (desc).
    let bid_seqs: Vec<u64> = con
        .zrevrange(BIDS_SORTED_SET, 0, -1)
        .await
        .unwrap_or_default();

    if bid_seqs.is_empty() {
        return None;
    }

    // Fetch all bid data from the hash in one command.
    let bid_jsons: Vec<String> = con.hget(BIDS_HASH, &bid_seqs).await.unwrap_or_default();

    // Deserialize and then sort correctly in memory to ensure FIFO for same-price bids.
    let mut bids: Vec<Bid> = bid_jsons
        .into_iter()
        .filter_map(|json| serde_json::from_str(&json).ok())
        .collect();

    // Sort by price (desc) and then by sequence number (asc).
    // Redis does NOT keep the FIFO order properly
    bids.sort_by_key(|b| (std::cmp::Reverse(b.price), b.seq));

    let mut pipe = redis::pipe();
    let mut allocation_deltas: HashMap<String, u64> = HashMap::new();
    let mut bids_to_remove: Vec<u64> = Vec::new();
    let mut bids_to_update: Vec<(u64, String)> = Vec::new();

    // Process the correctly sorted bids.
    for mut bid in bids {
        if supply == 0 {
            break;
        }

        let allocated = supply.min(bid.volume);
        supply -= allocated;
        bid.volume -= allocated;
        *allocation_deltas.entry(bid.username.clone()).or_insert(0) += allocated;

        if bid.volume == 0 {
            bids_to_remove.push(bid.seq);
        } else {
            let updated_bid_json = serde_json::to_string(&bid).ok()?;
            bids_to_update.push((bid.seq, updated_bid_json));
        }
    }

    // Build the update pipeline
    if !bids_to_remove.is_empty() {
        pipe.hdel(BIDS_HASH, &bids_to_remove)
            .zrem(BIDS_SORTED_SET, &bids_to_remove);
    }

    if !bids_to_update.is_empty() {
        pipe.hset_multiple(BIDS_HASH, &bids_to_update);
    }

    pipe.set(SUPPLY_KEY, supply);

    let mut updated_totals = HashMap::new();
    for (username, delta) in &allocation_deltas {
        pipe.hincr(ALLOCATIONS_HASH, username, *delta);
    }

    // Execute the pipeline of updates
    let _: () = pipe.query_async(con).await.ok()?;

    // Get the new total allocations for the affected users
    if !allocation_deltas.is_empty() {
        let usernames: Vec<_> = allocation_deltas.keys().cloned().collect();
        let new_totals: Vec<u64> = con
            .hget(ALLOCATIONS_HASH, &usernames)
            .await
            .unwrap_or_default();

        for (username, new_total) in usernames.into_iter().zip(new_totals.into_iter()) {
            updated_totals.insert(username, new_total);
        }
    }

    if updated_totals.is_empty() {
        None
    } else {
        Some(updated_totals)
    }
}
