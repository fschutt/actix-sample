// src/kafka.rs

#![cfg(feature = "kafka")]

//! Kafka integration for request logging (Write-Ahead-Log).
//!
//! To use, enable the `kafka` feature and set the `KAFKA_BROKERS` environment variable.
//! For example: `KAFKA_BROKERS="localhost:9092" cargo run --features kafka,logging`
//!
//! You may need to create the topic first:
//!
//! ```sh
//! # In your Kafka container/instance
//! kafka-topics.sh --create --topic vms_commands --bootstrap-server localhost:9092
//! ```

use std::{
    env,
    sync::{Arc, Mutex},
    time::Duration,
};

use kafka::producer::{Producer, Record, RequiredAcks};
#[cfg(feature = "logging")]
use log::{error, info, warn};
use serde::Serialize;
use tokio::{task, time::sleep}; // <-- Added tokio::time::sleep

use crate::{BuyRequest, SellRequest};

/// The single topic used for the Write-Ahead-Log to preserve total event order.
const KAFKA_COMMANDS_TOPIC: &str = "vms_commands";

#[derive(Serialize)]
struct ResetPayload {}

/// A thread-safe wrapper around the Kafka producer to log incoming requests.
#[derive(Clone)]
pub struct KafkaLogger {
    producer: Arc<Mutex<Producer>>,
}

/// A generic envelope for all commands sent to Kafka.
#[derive(Serialize)]
struct KafkaCommand<'a, T: Serialize> {
    command_type: &'a str,
    payload: T,
}

impl KafkaLogger {
    /// Creates a new `KafkaLogger` by attempting to connect to the brokers specified
    /// in the `KAFKA_BROKERS` environment variable. This function INCLUDES RETRY LOGIC
    /// to handle startup race conditions in orchestrated environments like Kubernetes
    pub async fn connect() -> Result<Self, String> {
        let max_attempts = 50;
        let mut attempts = 0;
        let mut delay = Duration::from_secs(1);

        loop {
            match Self::new() {
                Ok(logger) => {
                    info!("Successfully connected to Kafka brokers.");
                    return Ok(logger);
                }
                Err(e) => {
                    attempts += 1;
                    if attempts >= max_attempts {
                        let err_msg = format!(
                            "Failed to connect to Kafka after {} attempts: {}",
                            max_attempts, e
                        );
                        error!("{}", err_msg);
                        return Err(err_msg);
                    }
                    warn!(
                        "Failed to connect to Kafka (attempt {}/{}), retrying in {:?}... Error: {}",
                        attempts, max_attempts, delay, e
                    );
                    sleep(delay).await;
                    delay = (delay * 2).min(Duration::from_secs(10));
                }
            }
        }
    }

    /// Attempts a single connection to Kafka brokers specified in
    /// the `KAFKA_BROKERS` environment variable, WITHOUT retries
    ///
    /// Returns an error string on failure.
    pub fn new() -> Result<Self, String> {
        let brokers_str =
            env::var("KAFKA_BROKERS").unwrap_or_else(|_| "127.0.0.1:9092".to_string());
        let brokers: Vec<String> = brokers_str
            .split(',')
            .map(|s| s.trim().to_owned())
            .collect();

        info!("Attempting to connect to Kafka brokers: {:?}", brokers);

        let producer = Producer::from_hosts(brokers)
            .with_ack_timeout(Duration::from_secs(1))
            .with_required_acks(RequiredAcks::One)
            .create()
            .map_err(|e| format!("Failed to create Kafka producer: {}", e))?;

        Ok(Self {
            producer: Arc::new(Mutex::new(producer)),
        })
    }

    /// Logs a serializable command to the Kafka topic.
    ///
    /// This is an async method that uses `tokio::task::spawn_blocking` to avoid
    /// blocking the Actix worker thread, as the underlying `kafka-rust` client is synchronous
    async fn log_command<T: Serialize + Send + 'static>(
        &self,
        command_type: &'static str,
        payload_data: T,
    ) -> Result<(), String> {
        let command = KafkaCommand {
            command_type,
            payload: payload_data,
        };
        let payload_json = serde_json::to_string(&command)
            .map_err(|e| format!("Failed to serialize Kafka command: {}", e))?;

        let producer_clone = self.producer.clone();

        // The synchronous Kafka send operation is moved to a blocking-safe thread.
        task::spawn_blocking(move || {
            let mut producer_guard = producer_clone.lock().unwrap();
            let record = Record::from_value(KAFKA_COMMANDS_TOPIC, payload_json.as_bytes());
            producer_guard.send(&record)
        })
        .await
        .map_err(|e| format!("Kafka logging task panicked or was cancelled: {}", e))?
        .map_err(|e| format!("Failed to send message to Kafka: {}", e))?;

        Ok(())
    }

    /// Logs a `/buy` request.
    pub async fn log_buy(&self, req: BuyRequest) -> Result<(), String> {
        self.log_command("buy", req).await
    }

    /// Logs a `/sell` request.
    pub async fn log_sell(&self, req: SellRequest) -> Result<(), String> {
        self.log_command("sell", req).await
    }

    /// Logs a `/reset` request.
    pub async fn log_reset(&self) -> Result<(), String> {
        self.log_command("reset", &ResetPayload {}).await
    }
}
