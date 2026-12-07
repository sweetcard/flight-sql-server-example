use std::sync::Arc;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;
use tonic::Status;

use crate::error::FlightSqlError;

/// Concurrency limiter for query execution integrated with graceful shutdown.
pub struct QueryGate {
    semaphore: Arc<Semaphore>,
    shutdown: CancellationToken,
}

impl QueryGate {
    pub fn new(max_concurrent: u32, shutdown: CancellationToken) -> Self {
        let permits = if max_concurrent == 0 {
            usize::MAX / 2
        } else {
            max_concurrent as usize
        };
        Self {
            semaphore: Arc::new(Semaphore::new(permits)),
            shutdown,
        }
    }

    pub async fn acquire_owned(&self) -> Result<OwnedSemaphorePermit, Status> {
        tokio::select! {
            biased;
            _ = self.shutdown.cancelled() => {
                Err(Status::from(FlightSqlError::ShuttingDown))
            }
            permit = Arc::clone(&self.semaphore).acquire_owned() => {
                permit.map_err(|_| Status::from(FlightSqlError::ShuttingDown))
            }
        }
    }
}
