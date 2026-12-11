mod export;
mod record;

use std::io;
use std::path::Path;
use std::time::Duration;

use thiserror::Error;
use uuid::Uuid;

use crate::ingest::batch::{Batch, BatchError, MAX_PAYLOAD_BYTES, Source};
use crate::ingest::delivery::{Publisher, SendError, Sender};

use export::{Export, ReadLine};

const BATCH_NAMESPACE: Uuid = Uuid::from_u128(0x84de_b5a9_0620_47f6_85f1_48a9_b049_ca25);
const MAX_BATCH_EVENTS: usize = 500;
const POLL_INTERVAL: Duration = Duration::from_millis(250);

#[derive(Debug, Error)]
pub(crate) enum CollectError {
    #[error("could not read the Tetragon export")]
    Export(#[from] io::Error),
    #[error(transparent)]
    Send(#[from] SendError<BatchError>),
}

pub(crate) async fn collect<P: Publisher>(
    path: &Path,
    sender: &Sender<P>,
) -> Result<(), CollectError> {
    let mut export = Export::default();
    let mut buffer = Vec::new();
    let mut payload = Vec::new();
    let mut events = 0;

    loop {
        match export.read_line(path, &mut buffer).await? {
            ReadLine::Complete => {
                let record = record::select(&buffer);
                buffer.clear();
                let Some(record) = record else { continue };
                if record.len() >= MAX_PAYLOAD_BYTES {
                    tracing::warn!("Tetragon event exceeds the ingest limit");
                    continue;
                }
                if events == MAX_BATCH_EVENTS
                    || payload.len() + record.len() + 1 > MAX_PAYLOAD_BYTES
                {
                    publish(sender, std::mem::take(&mut payload)).await?;
                    events = 0;
                }
                payload.extend_from_slice(&record);
                payload.push(b'\n');
                events += 1;
            }
            ReadLine::Oversized => tracing::warn!("Tetragon export line exceeds the ingest limit"),
            ReadLine::Pending => {
                if events > 0 {
                    publish(sender, std::mem::take(&mut payload)).await?;
                    events = 0;
                }
                tokio::time::sleep(POLL_INTERVAL).await;
            }
        }
    }
}

struct ProcessBatch(Vec<u8>);

impl TryFrom<ProcessBatch> for Batch {
    type Error = BatchError;

    fn try_from(events: ProcessBatch) -> Result<Self, Self::Error> {
        let id = Uuid::new_v5(&BATCH_NAMESPACE, &events.0);
        Self::new(Source::Tetragon, id, events.0)
    }
}

async fn publish<P: Publisher>(
    sender: &Sender<P>,
    payload: Vec<u8>,
) -> Result<(), SendError<BatchError>> {
    let id = sender.send(ProcessBatch(payload)).await?;
    tracing::debug!(batch_id = %id, "Tetragon batch queued");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_preserves_tetragon_batch_source_id_and_payload() -> Result<(), BatchError> {
        let mut payload =
            br#"{"process_exec":{"process":{"pod":{"namespace":"default","name":"app"}}}}"#
                .to_vec();
        payload.push(b'\n');
        let batch = Batch::try_from(ProcessBatch(payload.clone()))?;

        assert!(matches!(batch.source, Source::Tetragon));
        assert_eq!(batch.id, Uuid::new_v5(&BATCH_NAMESPACE, &payload));
        assert_eq!(batch.payload, payload);
        Ok(())
    }
}
