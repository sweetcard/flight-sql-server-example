use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use arrow::array::RecordBatch;
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::FlightData;
use arrow_schema::Schema;
use futures::{Stream, StreamExt};
use tokio::time::{interval, Interval};
use tonic::Status;

const KEEPALIVE_INTERVAL_SECS: u64 = 5;

/// Stream wrapper that injects empty heartbeat RecordBatches at regular intervals
/// to prevent client/proxy timeouts on long-running queries.
pub struct KeepAliveStream {
    inner: Pin<Box<dyn Stream<Item = Result<FlightData, Status>> + Send>>,
    heartbeat_timer: Interval,
    schema: Arc<Schema>,
    finished: bool,
}

impl KeepAliveStream {
    pub fn wrap(
        inner: Pin<Box<dyn Stream<Item = Result<FlightData, Status>> + Send>>,
        schema: Arc<Schema>,
    ) -> Self {
        Self {
            inner,
            heartbeat_timer: interval(Duration::from_secs(KEEPALIVE_INTERVAL_SECS)),
            schema,
            finished: false,
        }
    }

    fn heartbeat_data(&self) -> Result<FlightData, Status> {
        let empty_batch = RecordBatch::new_empty(self.schema.clone());
        let mut encoder = FlightDataEncoderBuilder::new()
            .with_schema(self.schema.clone())
            .build(futures::stream::once(async move { Ok(empty_batch) }));

        // Get the first (and only) FlightData from the encoder
        // This is synchronous because we're encoding a single empty batch
        match futures::executor::block_on(encoder.next()) {
            Some(Ok(data)) => Ok(data),
            Some(Err(e)) => Err(Status::internal(format!("Heartbeat encode error: {e}"))),
            None => Err(Status::internal("Heartbeat encode returned nothing")),
        }
    }
}

impl Stream for KeepAliveStream {
    type Item = Result<FlightData, Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.finished {
            return Poll::Ready(None);
        }

        // Try the inner stream first
        match self.inner.as_mut().poll_next(cx) {
            Poll::Ready(Some(item)) => {
                // Reset the heartbeat timer on real data
                self.heartbeat_timer.reset();
                return Poll::Ready(Some(item));
            }
            Poll::Ready(None) => {
                self.finished = true;
                return Poll::Ready(None);
            }
            Poll::Pending => {}
        }

        // If inner is pending, check if we need a heartbeat
        match self.heartbeat_timer.poll_tick(cx) {
            Poll::Ready(_) => Poll::Ready(Some(self.heartbeat_data())),
            Poll::Pending => Poll::Pending,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int32Array;
    use arrow_schema::{DataType, Field};
    use futures::TryStreamExt;

    fn test_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, false)]))
    }

    #[tokio::test]
    async fn test_keepalive_passes_through_data() {
        let schema = test_schema();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();

        let data_stream = FlightDataEncoderBuilder::new()
            .with_schema(schema.clone())
            .build(futures::stream::once(async move { Ok(batch) }))
            .map_err(Status::from);

        let mut ka = KeepAliveStream::wrap(Box::pin(data_stream), schema);

        // Should get data items
        let mut count = 0;
        while let Some(result) = ka.next().await {
            assert!(result.is_ok());
            count += 1;
            if count >= 2 {
                break; // schema + data
            }
        }
        assert!(count >= 1);
    }

    #[tokio::test]
    async fn test_keepalive_empty_stream() {
        let schema = test_schema();
        let empty_stream = futures::stream::empty::<Result<FlightData, Status>>();

        let mut ka = KeepAliveStream::wrap(Box::pin(empty_stream), schema);

        // Empty stream should end immediately
        let item = ka.next().await;
        assert!(item.is_none());
    }
}
