#![cfg_attr(feature = "coverage", coverage(off))]
//! Module for unit tests

// Original imports
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex, RwLock,
    },
    time::Duration,
};

// Additional imports for the corrected concurrent test
use actix_web::dev::{Service, ServiceResponse};
use actix_web::{test, web, App, Error};
use rand::Rng;
use tokio::sync::{broadcast, mpsc, oneshot};

use crate::{
    allocation, buy, main_loop, processor, reset, sell, AllocationReader, Bid, BroadcastMessage,
    Command, CommandSender, KafkaLogger,
};

/// Helper to initialize logging for tests.
/// Ensures that log messages are captured by the test runner.
#[cfg(feature = "logging")]
fn init_logging() {
    // try_init() is used to prevent panic if the logger is already initialized.
    let _ = env_logger::builder().is_test(true).try_init();
}

/// Test App setup helper for single-threaded tests
async fn setup_test_app() -> (
    Arc<
        impl actix_web::dev::Service<
            actix_http::Request,
            Response = actix_web::dev::ServiceResponse,
            Error = actix_web::Error,
        >,
    >,
    Arc<RwLock<HashMap<String, u64>>>,
) {
    #[cfg(feature = "logging")]
    init_logging();

    let next_seq = Arc::new(AtomicU64::new(0));
    let test_visible_allocations = Arc::new(RwLock::new(HashMap::new()));

    let (tx, rx) = mpsc::channel(100);
    let (alloc_tx, _) = broadcast::channel(16);

    tokio::spawn(processor(rx, alloc_tx.clone()));

    let mut test_alloc_rx = alloc_tx.subscribe();
    let listener_handle = test_visible_allocations.clone();
    tokio::spawn(async move {
        while let Ok(message) = test_alloc_rx.recv().await {
            match message {
                BroadcastMessage::AllocationUpdates(new_allocs) => {
                    let mut cache = listener_handle.write().unwrap();
                    for (username, new_total) in new_allocs {
                        cache.insert(username, new_total);
                    }
                }
                BroadcastMessage::ResetState(s) => {
                    listener_handle.write().unwrap().clear();
                    let _ = s.send(()).await;
                }
            }
        }
    });

    let kafka_logger = KafkaLogger::connect()
        .await
        .expect("Failed to create test logger");
    let sender = CommandSender { sender: tx };
    let reader = AllocationReader {
        allocations: test_visible_allocations.clone(),
    };

    let app = test::init_service(
        App::new()
            .app_data(web::Data::new(sender))
            .app_data(web::Data::new(reader))
            .app_data(web::Data::new(next_seq))
            .app_data(web::Data::new(kafka_logger))
            .service(buy)
            .service(sell)
            .service(allocation)
            .service(reset),
    )
    .await;

    (Arc::new(app), test_visible_allocations)
}

// Single-threaded test helpers

async fn post_buy(
    app: &impl actix_web::dev::Service<
        actix_http::Request,
        Response = actix_web::dev::ServiceResponse,
        Error = actix_web::Error,
    >,
    username: &str,
    volume: u64,
    price: u64,
) {
    let req_body = format!(
        r#"{{"username":"{}","volume":{},"price":{}}}"#,
        username, volume, price
    );
    let req = test::TestRequest::post()
        .uri("/buy")
        .insert_header(("Content-Type", "application/json"))
        .set_payload(req_body)
        .to_request();
    let resp = test::call_service(app, req).await;
    assert!(resp.status().is_success());
}

async fn post_sell(
    app: &impl actix_web::dev::Service<
        actix_http::Request,
        Response = actix_web::dev::ServiceResponse,
        Error = actix_web::Error,
    >,
    volume: u64,
) {
    let req_body = format!(r#"{{"volume":{}}}"#, volume);
    let req = test::TestRequest::post()
        .uri("/sell")
        .insert_header(("Content-Type", "application/json"))
        .set_payload(req_body)
        .to_request();
    let resp = test::call_service(app, req).await;
    assert!(resp.status().is_success());
}

async fn get_allocation(
    app: &impl actix_web::dev::Service<
        actix_http::Request,
        Response = actix_web::dev::ServiceResponse,
        Error = actix_web::Error,
    >,
    username: &str,
) -> u64 {
    let encoded_username = urlencoding::encode(username);
    let uri = format!("/allocation?username={}", encoded_username);
    let req = test::TestRequest::get().uri(&uri).to_request();
    let resp = test::call_service(app, req).await;
    assert!(resp.status().is_success());
    let body = test::read_body(resp).await;
    String::from_utf8(body.to_vec()).unwrap().parse().unwrap()
}

#[actix_web::test]
#[cfg(feature = "sync")]
async fn test_full_scenario() {
    let (app, _) = setup_test_app().await;

    post_buy(&*app, "u1", 100, 3).await;
    post_buy(&*app, "u2", 150, 2).await;
    post_buy(&*app, "u3", 50, 4).await;
    assert_eq!(get_allocation(&*app, "u1").await, 0);
    assert_eq!(get_allocation(&*app, "u2").await, 0);
    assert_eq!(get_allocation(&*app, "u3").await, 0);

    post_sell(&*app, 250).await;
    assert_eq!(get_allocation(&*app, "u3").await, 50);
    assert_eq!(get_allocation(&*app, "u1").await, 100);
    assert_eq!(get_allocation(&*app, "u2").await, 100);

    // To verify the remaining bid, we can add more supply and see who gets it.
    post_sell(&*app, 100).await;
    assert_eq!(get_allocation(&*app, "u2").await, 150); // u2 gets the remaining 50
}

#[actix_web::test]
#[cfg(feature = "sync")]
async fn test_fifo_at_same_price() {
    let (app, _) = setup_test_app().await;

    post_buy(&*app, "u1", 100, 5).await; // Arrived first
    post_buy(&*app, "u2", 100, 5).await; // Arrived second
    post_sell(&*app, 100).await;
    assert_eq!(get_allocation(&*app, "u1").await, 100);
    assert_eq!(get_allocation(&*app, "u2").await, 0);

    post_sell(&*app, 50).await;
    assert_eq!(get_allocation(&*app, "u2").await, 50);
}

#[actix_web::test]
#[cfg(feature = "sync")]
async fn test_supply_arrives_first() {
    let (app, _) = setup_test_app().await;

    post_sell(&*app, 75).await;
    post_buy(&*app, "u1", 100, 10).await;

    assert_eq!(get_allocation(&*app, "u1").await, 75);

    // Check that the remaining bid is still active
    post_sell(&*app, 25).await;
    assert_eq!(get_allocation(&*app, "u1").await, 100);
}

#[actix_web::test]
#[cfg(feature = "sync")]
async fn test_allocation_endpoint_errors() {
    use actix_web::web::Bytes;
    let (app, _) = setup_test_app().await;

    let req = test::TestRequest::get().uri("/allocation").to_request();
    let resp = test::call_service(&*app, req).await;
    assert!(resp.status().is_client_error());
    let body = test::read_body(resp).await;
    assert_eq!(body, Bytes::from_static(b"Missing username parameter"));

    assert_eq!(get_allocation(&*app, "non_existent_user").await, 0);
}

#[actix_web::test]
#[cfg(feature = "sync")]
async fn test_zero_volume_inputs() {
    let (app, allocations) = setup_test_app().await;

    post_buy(&*app, "u1", 0, 10).await;

    // The actor should ignore the zero-volume bid.
    assert!(
        allocations.read().unwrap().is_empty(),
        "Allocations map should be empty after a zero-volume bid"
    );

    post_buy(&*app, "u2", 50, 5).await;
    post_sell(&*app, 0).await; // This should not trigger a broadcast.

    assert_eq!(get_allocation(&*app, "u2").await, 0);

    // Also verify directly that u2 was not added to the allocations map.
    assert!(allocations.read().unwrap().get("u2").is_none());
}

#[actix_web::test]
#[cfg(feature = "sync")]
async fn test_multiple_bids_from_same_user() {
    let (app, _) = setup_test_app().await;

    post_buy(&*app, "user_a", 10, 5).await;
    post_buy(&*app, "user_b", 10, 6).await;
    post_buy(&*app, "user_a", 10, 7).await;
    post_sell(&*app, 25).await;

    // Allocation: 10 to user_a (price 7), 10 to user_b (price 6), 5 to user_a (price 5)
    assert_eq!(get_allocation(&*app, "user_b").await, 10);
    assert_eq!(get_allocation(&*app, "user_a").await, 15);

    // Add more supply to fill user_a's remaining bid
    post_sell(&*app, 5).await;
    assert_eq!(get_allocation(&*app, "user_a").await, 20);
}

#[actix_web::test]
#[cfg(feature = "sync")]
async fn test_supply_exceeds_all_demand() {
    let (app, _) = setup_test_app().await;

    post_buy(&*app, "u1", 10, 100).await;
    post_buy(&*app, "u2", 20, 90).await;
    post_sell(&*app, 50).await;

    assert_eq!(get_allocation(&*app, "u1").await, 10);
    assert_eq!(get_allocation(&*app, "u2").await, 20);

    // 20 supply should remain. Test by adding a new bid.
    post_buy(&*app, "u3", 15, 80).await;
    assert_eq!(get_allocation(&*app, "u3").await, 15);

    // 5 supply should still remain.
    post_buy(&*app, "u4", 10, 70).await;
    assert_eq!(get_allocation(&*app, "u4").await, 5);
}

#[actix_web::test]
#[cfg(feature = "sync")]
async fn test_interleaved_buy_sell_chaos() {
    let (app, _) = setup_test_app().await;

    post_buy(&*app, "u1", 10, 10).await;
    post_buy(&*app, "u2", 20, 9).await;
    post_sell(&*app, 5).await; // Partially fills u1
    assert_eq!(get_allocation(&*app, "u1").await, 5);
    assert_eq!(get_allocation(&*app, "u2").await, 0);

    post_buy(&*app, "u3", 15, 10).await; // u3 bids at same price as u1, but later
    post_sell(&*app, 30).await; // Fills remaining 5 for u1, all 15 for u3, and 10 for u2

    assert_eq!(get_allocation(&*app, "u1").await, 10); // 5 + 5
    assert_eq!(get_allocation(&*app, "u3").await, 15);
    assert_eq!(get_allocation(&*app, "u2").await, 10);

    // u2 should have a remaining bid of 10.
    post_sell(&*app, 100).await;
    assert_eq!(get_allocation(&*app, "u2").await, 20); // 10 + 10
}

#[actix_web::test]
#[cfg(feature = "sync")]
async fn test_username_with_special_chars() {
    let (app, _) = setup_test_app().await;

    let username1 = "user-❤️-1";
    let username2 = "用户一";

    post_buy(&*app, username1, 100, 10).await;
    post_buy(&*app, username2, 50, 20).await;
    post_sell(&*app, 75).await;

    // User2 has higher price, gets filled first (50)
    // Remaining supply (25) goes to user1
    assert_eq!(get_allocation(&*app, username2).await, 50);
    assert_eq!(get_allocation(&*app, username1).await, 25);
}

#[actix_web::test]
#[cfg(feature = "sync")]
async fn test_reset_endpoint() {
    let (app, _) = setup_test_app().await;

    // 1. Create some state
    post_buy(&*app, "reset_user", 100, 10).await;
    post_sell(&*app, 50).await;
    assert_eq!(get_allocation(&*app, "reset_user").await, 50);

    // 2. Call the reset endpoint
    let req = test::TestRequest::get().uri("/reset").to_request();
    let resp = test::call_service(&*app, req).await;
    assert!(resp.status().is_success());

    // 3. Verify state is cleared
    assert_eq!(get_allocation(&*app, "reset_user").await, 0);

    // 4. Verify that new bids are processed from a clean state (seq counter is reset)
    post_buy(&*app, "new_user1", 10, 5).await; // Should get seq=0
    post_buy(&*app, "new_user2", 10, 5).await; // Should get seq=1
    post_sell(&*app, 15).await;

    // new_user1 should be fully allocated, new_user2 should be partially allocated
    assert_eq!(get_allocation(&*app, "new_user1").await, 10);
    assert_eq!(get_allocation(&*app, "new_user2").await, 5);
}

#[actix_web::test]
#[cfg(feature = "sync")]
async fn test_invalid_buy_requests() {
    let (app, _) = setup_test_app().await;

    // Test cases: (body, expected_error_message_part)
    let test_cases = vec![
        (
            r#"{"username":"","volume":10,"price":10}"#.to_string(),
            "Username",
        ),
        (
            r#"{"username":"lo...ng","volume":10,"price":10}"#.replace("...", &"o".repeat(100)),
            "Username",
        ),
        (
            r#"{"username":"user","volume":1000001,"price":10}"#.to_string(),
            "Volume",
        ),
        (
            r#"{"username":"user","volume":10,"price":1000001}"#.to_string(),
            "Price",
        ),
        (
            r#"{"username":"user","volume":10,"price":0}"#.to_string(),
            "Price",
        ),
    ];

    for (body, expected_error) in test_cases {
        let req = test::TestRequest::post()
            .uri("/buy")
            .insert_header(("Content-Type", "application/json"))
            .set_payload(body)
            .to_request();
        let resp = test::call_service(&*app, req).await;
        assert!(
            resp.status().is_client_error(),
            "Failed on body: {}",
            expected_error
        );
        let body_bytes = test::read_body(resp).await;
        let body_str = String::from_utf8(body_bytes.to_vec()).unwrap();
        assert!(
            body_str.contains(&expected_error),
            "Expected '{}' in '{}'",
            expected_error,
            body_str
        );
    }
}

#[actix_web::test]
#[cfg(feature = "sync")]
async fn test_processor_channel_closed() {
    let (tx, mut rx) = mpsc::channel(100);

    // Drop the receiver to close the channel
    rx.close();
    drop(rx);

    let kafka_logger = KafkaLogger::connect()
        .await
        .expect("failed to create Kafka logger");
    let sender = CommandSender { sender: tx };
    let reader = AllocationReader {
        allocations: Arc::new(RwLock::new(HashMap::new())),
    };
    let next_seq = Arc::new(AtomicU64::new(0));

    let app = test::init_service(
        App::new()
            .app_data(web::Data::new(sender))
            .app_data(web::Data::new(reader))
            .app_data(web::Data::new(next_seq))
            .app_data(web::Data::new(kafka_logger))
            .service(buy)
            .service(sell),
    )
    .await;

    // Test /buy endpoint
    let buy_req = test::TestRequest::post()
        .uri("/buy")
        .insert_header(("Content-Type", "application/json"))
        .set_payload(r#"{"username":"u1","volume":10,"price":10}"#)
        .to_request();
    let resp = test::call_service(&app, buy_req).await;
    assert_eq!(
        resp.status().as_u16(),
        500,
        "Buy request should fail when processor is down"
    );

    // Test /sell endpoint
    let sell_req = test::TestRequest::post()
        .uri("/sell")
        .insert_header(("Content-Type", "application/json"))
        .set_payload(r#"{"volume":100}"#)
        .to_request();
    let resp: ServiceResponse = test::call_service(&app, sell_req).await;
    assert_eq!(
        resp.status().as_u16(),
        500,
        "Sell request should fail when processor is down"
    );
}

#[actix_web::test]
#[cfg(feature = "sync")]
async fn test_reset_broadcast_and_worker_cache_clearing() {
    let (tx_cmd, rx_cmd) = mpsc::channel(100);
    let (tx_alloc, rx_alloc) = broadcast::channel(16);

    // Spawn the processor
    tokio::spawn(processor(rx_cmd, tx_alloc.clone()));

    let command_sender = CommandSender { sender: tx_cmd };
    let allocations_cache = Arc::new(RwLock::new(HashMap::<String, u64>::new()));

    // Simulate a worker's main_loop running in the background
    let _worker_task = tokio::spawn(main_loop(
        rx_alloc,
        allocations_cache.clone(),
        command_sender.clone(),
    ));

    // 1. Add some data to the system and verify the worker cache is updated
    let initial_update = HashMap::from([("user1".to_string(), 100u64)]);
    tx_alloc
        .send(BroadcastMessage::AllocationUpdates(initial_update))
        .unwrap();

    // Give the worker a moment to process the message
    tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

    {
        let cache = allocations_cache.read().unwrap();
        assert_eq!(*cache.get("user1").unwrap(), 100);
    }

    let (send_tx, send_rx) = oneshot::channel();

    // 2. Send a reset command and verify the worker cache is cleared
    command_sender
        .sender
        .send(Command::ResetState(send_tx))
        .await
        .unwrap();

    // Give the worker a moment to process the reset broadcast
    let _ = send_rx.await;

    {
        let cache = allocations_cache.read().unwrap();
        assert!(cache.is_empty(), "Worker cache should be empty after reset");
    }
}

#[actix_web::test]
#[cfg(not(feature = "sync"))]
async fn test_broadcast_lag_and_resync() {
    #[cfg(feature = "logging")]
    init_logging();

    // 1. Setup with a very small broadcast channel to easily induce lag.
    const BROADCAST_CAPACITY: usize = 2;
    let (tx_cmd, rx_cmd) = mpsc::channel(100);
    let (tx_alloc, _) = broadcast::channel(BROADCAST_CAPACITY);

    // Spawn the processor that holds the authoritative state.
    tokio::spawn(processor(rx_cmd, tx_alloc.clone()));

    let command_sender = CommandSender { sender: tx_cmd };
    let allocations_cache = Arc::new(RwLock::new(HashMap::<String, u64>::new()));

    // 2. Subscribe the "worker" but DO NOT start its processing loop yet.
    let rx_alloc_worker = tx_alloc.subscribe();

    // 3. Create an initial state in the processor.
    // The processor will broadcast an update for "user_to_sync". This message
    // will occupy the first slot in the broadcast channel.
    command_sender
        .sender
        .send(Command::AddSupply((100, ())))
        .await
        .unwrap();
    let bid = Bid {
        username: "user_to_sync".to_string(),
        price: 10,
        volume: 100,
        seq: 0,
    };
    command_sender
        .sender
        .send(Command::PlaceBid((bid, ())))
        .await
        .unwrap();

    // Give the processor a moment to process the bid and broadcast the result.
    tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

    // 4. Now, flood the broadcast channel to force the first message (the important one)
    // to be dropped for our lagging receiver.
    for i in 0..BROADCAST_CAPACITY {
        let dummy_update = HashMap::from([(format!("dummy_user_{}", i), 999u64)]);
        // This will push the "user_to_sync" update out of the buffer for rx_alloc_worker
        let _ = tx_alloc.send(BroadcastMessage::AllocationUpdates(dummy_update));
    }

    // 5. Start the worker's main_loop. It will immediately realize it has lagged.
    let _worker_task = tokio::spawn(main_loop(
        rx_alloc_worker,
        allocations_cache.clone(),
        command_sender.clone(),
    ));

    // 6. Give the worker time to detect the lag, request a full sync from the
    // processor, and receive the authoritative state.
    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

    // 7. Verify the worker's cache. It should have successfully resynchronized
    // to the authoritative state from the processor, ignoring all the dummy
    // messages that caused the lag.
    let cache = allocations_cache.read().unwrap();
    assert_eq!(
        cache.len(),
        1,
        "Cache should have exactly one entry after resync"
    );
    assert_eq!(
        *cache.get("user_to_sync").unwrap(),
        100,
        "Cache should be correctly synced to the authoritative state"
    );
    assert!(
        cache.get("dummy_user_0").is_none(),
        "Dummy data used to induce lag should not be in the final cache"
    );
}

/// A simple, single-threaded implementation of the allocation logic for reference.
#[derive(Default, Debug)]
struct ReferenceOrderBook {
    seq_counter: u64,
    bids: Vec<Bid>,
    supply: u64,
    allocations: HashMap<String, u64>,
}

impl ReferenceOrderBook {
    fn add_bid(&mut self, username: String, volume: u64, price: u64) {
        if volume == 0 {
            return;
        }
        self.seq_counter += 1;
        self.bids.push(Bid {
            username,
            price,
            volume,
            seq: self.seq_counter,
        });
        self.process_allocations();
    }

    fn add_supply(&mut self, volume: u64) {
        if volume == 0 {
            return;
        }
        self.supply += volume;
        self.process_allocations();
    }

    fn process_allocations(&mut self) {
        if self.supply == 0 {
            return;
        }
        self.bids
            .sort_by_key(|b| (std::cmp::Reverse(b.price), b.seq));

        self.bids.retain_mut(|bid| {
            if self.supply == 0 {
                return true;
            }

            let allocated = self.supply.min(bid.volume);
            self.supply -= allocated;
            bid.volume -= allocated;
            *self.allocations.entry(bid.username.clone()).or_insert(0) += allocated;

            bid.volume > 0
        });
    }
}

// HTTP Client Helpers for "correctness" Test

/// Helper to send a buy request to an in-process test service.
async fn http_post_buy(
    app: &impl Service<
        actix_http::Request,
        Response = actix_web::dev::ServiceResponse,
        Error = actix_web::Error,
    >,
    username: &str,
    volume: u64,
    price: u64,
) {
    let req = test::TestRequest::post()
        .uri("/buy")
        .set_json(&serde_json::json!({
            "username": username,
            "volume": volume,
            "price": price
        }))
        .to_request();
    let resp = test::call_service(app, req).await;
    assert!(resp.status().is_success());
}

/// Helper to send a sell request to an in-process test service.
async fn http_post_sell(
    app: &impl Service<
        actix_http::Request,
        Response = actix_web::dev::ServiceResponse,
        Error = actix_web::Error,
    >,
    volume: u64,
) {
    let req = test::TestRequest::post()
        .uri("/sell")
        .set_json(&serde_json::json!({ "volume": volume }))
        .to_request();
    let resp = test::call_service(app, req).await;
    assert!(resp.status().is_success());
}

/// Helper to get an allocation from an in-process test service.
async fn http_get_allocation(
    app: &impl Service<
        actix_http::Request,
        Response = actix_web::dev::ServiceResponse,
        Error = actix_web::Error,
    >,
    username: &str,
) -> u64 {
    let encoded_username = urlencoding::encode(username);
    let uri = format!("/allocation?username={}", encoded_username);
    let req = test::TestRequest::get().uri(&uri).to_request();
    let resp = test::call_service(app, req).await;
    assert!(resp.status().is_success());
    let body = test::read_body(resp).await;
    String::from_utf8(body.to_vec()).unwrap().parse().unwrap()
}

/// Runs a simulation by initializing a test service in-process and hitting it from
/// multiple tasks, while simultaneously updating a local reference model.
#[actix_web::test]
#[cfg(feature = "sync")]
async fn test_correctness_simulation() {
    const TEST_DURATION_SECONDS: u64 = 5;
    const NUM_BUYERS: usize = 10;
    const NUM_SELLERS: usize = 2;
    const USERNAMES: &[&str] = &["alice", "bob", "charlie", "david", "eve"];

    #[cfg(feature = "logging")]
    init_logging();

    // Setup application state and actor
    let next_seq = Arc::new(AtomicU64::new(0));
    let allocations = Arc::new(RwLock::new(HashMap::new()));
    let (tx, rx) = mpsc::channel(100);

    // Use the sender and create a receiver for the listener task.
    let (alloc_tx, mut alloc_rx) = broadcast::channel(16);

    tokio::spawn(processor(rx, alloc_tx));

    let kafka_logger = KafkaLogger::connect()
        .await
        .expect("failed to create Kafka logger");
    let sender = CommandSender { sender: tx };
    let reader = AllocationReader {
        allocations: allocations.clone(), // Clone the Arc for the reader
    };

    // Spawn the missing listener task to update the shared `allocations` map.
    let listener_handle = allocations.clone(); // Clone the Arc for the listener
    tokio::spawn(async move {
        while let Ok(message) = alloc_rx.recv().await {
            match message {
                BroadcastMessage::AllocationUpdates(new_allocs) => {
                    let mut cache = listener_handle.write().unwrap();
                    for (username, new_total) in new_allocs {
                        cache.insert(username, new_total);
                    }
                }
                BroadcastMessage::ResetState(s) => {
                    listener_handle.write().unwrap().clear();
                    let _ = s.send(()).await;
                }
            }
        }
    });

    // Initialize the test service in-process
    //
    // The service is not Send + Sync, so it must stay on the test thread.
    let app_service = test::init_service(
        App::new()
            .app_data(web::Data::new(sender.clone()))
            .app_data(web::Data::new(reader.clone()))
            .app_data(web::Data::new(next_seq.clone()))
            .app_data(web::Data::new(kafka_logger.clone()))
            .service(buy)
            .service(sell)
            .service(allocation)
            .service(reset),
    )
    .await;

    let mut reference = ReferenceOrderBook::default();
    let mut rng = rand::thread_rng();

    // The ratio of buy to sell events, to simulate concurrent workers.
    let total_actions = NUM_BUYERS + NUM_SELLERS;
    let sell_probability = NUM_SELLERS as f64 / total_actions as f64;

    println!(
        "Running single-threaded correctness simulation for {} seconds...",
        TEST_DURATION_SECONDS
    );

    let start_time = tokio::time::Instant::now();
    while start_time.elapsed() < Duration::from_secs(TEST_DURATION_SECONDS) {
        if rng.gen_bool(sell_probability) {
            // Simulate a "sell" event
            let volume = rng.gen_range(50..=500);

            // We await each call, so they are sequential, but the order is random.
            http_post_sell(&app_service, volume).await;
            reference.add_supply(volume);
        } else {
            // Simulate a "buy" event
            let username = USERNAMES[rng.gen_range(0..USERNAMES.len())];
            let volume = rng.gen_range(10..=200);
            let price = rng.gen_range(1..=10);

            http_post_buy(&app_service, username, volume, price).await;
            reference.add_bid(username.to_string(), volume, price);
        }

        // Yield to allow the background processor actor to run.
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    println!("Stopping simulation and verifying results...");
    // Give the processor a moment to handle any final commands in its queue
    tokio::time::sleep(Duration::from_millis(200)).await;

    println!("--- Verifying Final Allocations ---");
    let expected_allocations = reference.allocations.clone();
    let mut mismatches = 0;

    // Use a combined set of all users who ever bid for verification
    let all_users: Vec<_> = USERNAMES.iter().map(|s| s.to_string()).collect();

    for username in all_users {
        let expected_volume = expected_allocations.get(&username).copied().unwrap_or(0);
        // Query the live service for its state
        let actual_volume = http_get_allocation(&app_service, &username).await;

        if expected_volume == actual_volume {
            println!(
                "[+] User '{}': OK (Expected: {}, Got: {})",
                username, expected_volume, actual_volume
            );
        } else {
            println!(
                "[X] User '{}': MISMATCH (Expected: {}, Got: {})",
                username, expected_volume, actual_volume
            );
            mismatches += 1;
        }
    }

    assert_eq!(
        mismatches, 0,
        "Found {} mismatches in final allocations",
        mismatches
    );
    println!("SUCCESS: All user allocations matched the reference implementation.");
}
