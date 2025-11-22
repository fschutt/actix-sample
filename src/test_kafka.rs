#[cfg(not(feature = "kafka"))]
use crate::{BuyRequest, SellRequest};

/// A stub for the KafkaLogger when the 'kafka' feature is not enabled.
#[cfg(not(feature = "kafka"))]
#[derive(Clone)]
pub struct KafkaLogger;

#[cfg(not(feature = "kafka"))]
#[allow(unused)]
impl KafkaLogger {
    /// Creates a new dummy logger.
    pub async fn connect() -> Result<Self, String> {
        Ok(Self)
    }
    /// Creates a new dummy logger.
    pub fn new() -> Result<Self, String> {
        Ok(Self)
    }
    /// A no-op logging method.
    pub async fn log_buy(&self, req: BuyRequest) -> Result<(), String> {
        Ok(())
    }
    /// A no-op logging method.
    pub async fn log_sell(&self, req: SellRequest) -> Result<(), String> {
        Ok(())
    }
    /// A no-op logging method.
    pub async fn log_reset(&self) -> Result<(), String> {
        Ok(())
    }
}
