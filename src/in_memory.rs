// src/in_memory.rs

use std::collections::{BTreeMap, HashMap};

#[cfg(feature = "logging")]
use log::debug;

use super::Bid;

/// The internal, mutable state owned exclusively by the **processing actor task**
#[derive(Default)]
pub struct ProcessorState {
    /// The order book of bids, sorted by price (descending) and then sequence number
    /// (ascending)
    pub(crate) bids: BTreeMap<(std::cmp::Reverse<u64>, u64), Bid>,
    /// The current available supply of VM-hours
    pub(crate) supply: u64,
    /// The authoritative, **SINGLE SOURCE OF TRUTH** map of user allocations
    pub(crate) allocations: HashMap<String, u64>,
}

/// Processes available supply and allocates it to the highest-priority bids.
///
/// Mutates the `state.supply` and `state.allocations` and returns a map of the
/// **new total allocations** for only the users whose allocations changed.
pub fn process_allocations(state: &mut ProcessorState) -> Option<HashMap<String, u64>> {
    if state.supply == 0 {
        debug!("process_allocations called but supply is zero. No work to do.");
        return None;
    }
    debug!("Starting allocation process with supply: {}", state.supply);

    let mut allocation_deltas: HashMap<String, u64> = HashMap::new();

    // Create a temporary Vec to iterate over bids, to avoid borrowing issues with BTreeMap
    let bid_keys: Vec<_> = state.bids.keys().cloned().collect();
    debug!("Found {} active bids to process.", bid_keys.len());

    for key in bid_keys {
        if state.supply == 0 {
            debug!("Supply exhausted. Breaking allocation loop.");
            break;
        }

        // Get the bid and process its `volume`
        if let Some(bid) = state.bids.get_mut(&key) {
            debug!(
                "Processing bid from '{}' for {} @ price {}. (Seq: {})",
                bid.username, bid.volume, bid.price, bid.seq
            );
            let allocated = state.supply.min(bid.volume);
            debug!("Allocating {} units to '{}'.", allocated, bid.username);
            state.supply -= allocated;
            *allocation_deltas.entry(bid.username.clone()).or_insert(0) += allocated;
            bid.volume -= allocated;
            debug!(
                "Remaining bid volume: {}. Remaining supply: {}.",
                bid.volume, state.supply
            );
        }
    }

    // Remove all bids that have been fully satisfied (volume is 0).
    let bids_before_retain = state.bids.len();
    state.bids.retain(|_, bid| bid.volume > 0);
    let bids_after_retain = state.bids.len();
    if bids_before_retain != bids_after_retain {
        debug!(
            "Removed {} fully satisfied bids.",
            bids_before_retain - bids_after_retain
        );
    }

    if !allocation_deltas.is_empty() {
        debug!(
            "Allocation resulted in changes for {} users.",
            allocation_deltas.len()
        );
        // NEW TOTALS for only the users that were changed
        let mut updated_totals = HashMap::new();

        for (username, delta) in allocation_deltas {
            let total = state.allocations.entry(username.clone()).or_insert(0);
            *total += delta;
            updated_totals.insert(username.clone(), *total);
            debug!("User '{}' new total allocation: {}.", username, *total);
        }
        return Some(updated_totals);
    }
    debug!("Allocation process finished with no changes to user totals.");
    None
}
