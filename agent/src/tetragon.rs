mod export;
mod record;

use std::io;
use std::path::Path;
use std::time::Duration;

use thiserror::Error;
use uuid::Uuid;

use crate::ingest::batch::{Batch, BatchError, MAX_PAYLOAD_BYTES, Source};
use crate::ingest::delivery::{DeliveryError, Publisher, deliver};

use export::{Export, ReadLine};

const BATCH_NAMESPACE: Uuid = Uuid::from_u128(0x84de_b5a9_0620_47f6_85f1_48a9_b049_ca25);
const MAX_BATCH_EVENTS: usize = 500;
const POLL_INTERVAL: Duration = Duration::from_millis(250);

#[derive(Debug, Error)]
pub(crate) enum CollectError<E: std::error::Error + 'static> {
    #[error("could not read the Tetragon export")]
    Export(#[from] io::Error),
    #[error(transparent)]
    Batch(#[from] BatchError),
    #[error(transparent)]
    Deliver(#[from] DeliveryError<E>),
}

pub(crate) async fn collect<P: Publisher>(
    path: &Path,
    publisher: &P,
) -> Result<(), CollectError<P::Error>> {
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
                    publish(publisher, std::mem::take(&mut payload)).await?;
                    events = 0;
                }
                payload.extend_from_slice(&record);
                payload.push(b'\n');
                events += 1;
            }
            ReadLine::Oversized => tracing::warn!("Tetragon export line exceeds the ingest limit"),
            ReadLine::Pending => {
                if events > 0 {
                    publish(publisher, std::mem::take(&mut payload)).await?;
                    events = 0;
                }
                tokio::time::sleep(POLL_INTERVAL).await;
            }
        }
    }
}

async fn publish<P: Publisher>(
    publisher: &P,
    payload: Vec<u8>,
) -> Result<(), CollectError<P::Error>> {
    let id = Uuid::new_v5(&BATCH_NAMESPACE, &payload);
    let batch = Batch::new(Source::Tetragon, id, payload)?;
    let receipt = deliver(publisher, batch).await?;
    tracing::debug!(batch_id = %id, duplicate = receipt.duplicate, "Tetragon batch accepted");
    Ok(())
}
