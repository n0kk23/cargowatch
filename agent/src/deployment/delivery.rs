use thiserror::Error;
use uuid::Uuid;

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
    let identity = format!(
        "{}/{}/{}",
        change.deployment_uid, change.previous_generation, change.generation
    );
    let id = Uuid::new_v5(&DEPLOYMENT_BATCH_NAMESPACE, identity.as_bytes());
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
