use sha1_smol::Sha1;
use thiserror::Error;
use uuid::{Builder, Bytes, Uuid};

use crate::ingest::batch::{Batch, BatchError, Source};
use crate::ingest::delivery::{DeliveryError, Publisher, deliver};

use super::change::Transition;

const DEPLOYMENT_BATCH_NAMESPACE: Uuid = Uuid::from_u128(0x38a1_ffe0_af90_4180_a1d8_00b1_efe4_6308);

#[derive(Debug, Error)]
pub(crate) enum PublishError<E: std::error::Error + 'static> {
    #[error("could not serialize the Deployment change")]
    Serialize(#[from] serde_json::Error),
    #[error(transparent)]
    Batch(#[from] BatchError),
    #[error(transparent)]
    Deliver(#[from] DeliveryError<E>),
}

pub(super) async fn publish<P: Publisher>(
    publisher: &P,
    change: Transition,
) -> Result<(), PublishError<P::Error>> {
    let id = batch_id(
        &change.deployment_uid,
        change.previous_generation,
        change.generation,
    );
    let payload = serde_json::to_vec(&change)?;
    let batch = match Batch::new(Source::DeploymentChange, id, payload) {
        Ok(batch) => batch,
        Err(BatchError::PayloadTooLarge) => {
            tracing::error!(batch_id = %id, "Deployment change exceeds the ingest limit");
            return Ok(());
        }
        Err(error) => return Err(error.into()),
    };

    let receipt = deliver(publisher, batch).await?;
    tracing::info!(
        batch_id = %id,
        duplicate = receipt.duplicate,
        namespace = %change.namespace,
        deployment = %change.deployment,
        previous_generation = change.previous_generation,
        generation = change.generation,
        "Deployment change accepted"
    );
    Ok(())
}

fn batch_id(deployment_uid: &str, previous_generation: i64, generation: i64) -> Uuid {
    let mut hash = Sha1::new();
    let mut number = itoa::Buffer::new();

    // Hash the UUID namespace followed by the existing UID/previous/generation key.
    hash.update(DEPLOYMENT_BATCH_NAMESPACE.as_bytes());
    hash.update(deployment_uid.as_bytes());
    hash.update(b"/");
    hash.update(number.format(previous_generation).as_bytes());
    hash.update(b"/");
    hash.update(number.format(generation).as_bytes());

    let digest = hash.digest().bytes();
    let mut bytes = Bytes::default();
    let uuid_length = bytes.len();
    // The 20-byte SHA-1 digest always contains the 16 bytes required by UUIDv5.
    bytes.copy_from_slice(&digest[..uuid_length]);
    Builder::from_sha1_bytes(bytes).into_uuid()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_batch_id_preserves_the_previous_uuid_v5_key() {
        for (uid, previous, current, key) in [
            ("deployment-uid", 2, 3, "deployment-uid/2/3"),
            (
                "deployment/例",
                i64::MIN,
                i64::MAX,
                "deployment/例/-9223372036854775808/9223372036854775807",
            ),
            ("", 0, 1, "/0/1"),
        ] {
            assert_eq!(
                batch_id(uid, previous, current),
                Uuid::new_v5(&DEPLOYMENT_BATCH_NAMESPACE, key.as_bytes())
            );
        }
    }
}
