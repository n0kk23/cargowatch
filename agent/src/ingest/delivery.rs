use std::error::Error as StdError;
use std::future::Future;

use thiserror::Error;
use uuid::Uuid;

use super::batch::Batch;

#[derive(Debug)]
pub(crate) struct Receipt {
    pub(crate) batch_id: Uuid,
    pub(crate) duplicate: bool,
}

pub(crate) trait Publisher {
    type Error: StdError + 'static;

    fn publish(&self, batch: Batch) -> impl Future<Output = Result<Receipt, Self::Error>> + Send;
}

#[derive(Debug, Error)]
pub(crate) enum DeliveryError<E: StdError + 'static> {
    #[error(transparent)]
    Publish(#[from] E),
    #[error("receipt batch ID does not match")]
    ReceiptMismatch,
}

pub(crate) async fn deliver<P: Publisher>(
    publisher: &P,
    batch: Batch,
) -> Result<Receipt, DeliveryError<P::Error>> {
    let id = batch.id;
    let receipt = publisher.publish(batch).await?;
    if receipt.batch_id != id {
        return Err(DeliveryError::ReceiptMismatch);
    }
    Ok(receipt)
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::future::ready;

    use super::*;

    struct PublisherStub(Uuid);

    impl Publisher for PublisherStub {
        type Error = Infallible;

        fn publish(
            &self,
            _batch: Batch,
        ) -> impl Future<Output = Result<Receipt, Self::Error>> + Send {
            ready(Ok(Receipt {
                batch_id: self.0,
                duplicate: true,
            }))
        }
    }

    #[tokio::test]
    async fn test_accepts_a_matching_receipt_and_rejects_a_mismatch()
    -> Result<(), Box<dyn StdError>> {
        let mut rng = fastrand::Rng::with_seed(1);
        let id = Uuid::from_u128(rng.u128(1..));
        let payload = vec![rng.u8(..)];
        let source = crate::ingest::batch::Source::KubernetesAudit;
        let batch = Batch::new(source, id, payload.clone())?;
        let receipt = deliver(&PublisherStub(id), batch).await?;
        assert_eq!(receipt.batch_id, id);
        assert!(receipt.duplicate);

        let batch = Batch::new(source, id, payload)?;
        let result = deliver(&PublisherStub(Uuid::nil()), batch).await;
        assert!(matches!(result, Err(DeliveryError::ReceiptMismatch)));
        Ok(())
    }
}
