use thiserror::Error;
use uuid::Uuid;

pub(crate) const MAX_PAYLOAD_BYTES: usize = 900_000;
const WEBHOOK_BATCH_NAMESPACE: Uuid = Uuid::from_u128(0x07da_243f_fee8_4c89_92ae_817e_375b_827d);

#[derive(Debug, Error)]
pub(crate) enum BatchError {
    #[error("batch ID must be a non-nil UUID")]
    NilId,
    #[error("Audit EventList is empty")]
    EmptyPayload,
    #[error("Audit EventList exceeds {MAX_PAYLOAD_BYTES} bytes")]
    PayloadTooLarge,
}

#[derive(Clone, Copy)]
pub(crate) struct BatchId(Uuid);

impl TryFrom<Uuid> for BatchId {
    type Error = BatchError;

    fn try_from(id: Uuid) -> Result<Self, Self::Error> {
        if id.is_nil() {
            return Err(BatchError::NilId);
        }
        Ok(Self(id))
    }
}

pub(crate) struct Batch {
    id: BatchId,
    payload: Vec<u8>,
}

impl Batch {
    pub(crate) fn from_webhook(payload: Vec<u8>) -> Result<Self, BatchError> {
        let id = BatchId(Uuid::new_v5(&WEBHOOK_BATCH_NAMESPACE, &payload));
        Self::new(id, payload)
    }

    pub(crate) fn new(id: BatchId, payload: Vec<u8>) -> Result<Self, BatchError> {
        if payload.is_empty() {
            return Err(BatchError::EmptyPayload);
        }
        if payload.len() > MAX_PAYLOAD_BYTES {
            return Err(BatchError::PayloadTooLarge);
        }
        Ok(Self { id, payload })
    }

    pub(crate) fn id(&self) -> Uuid {
        self.id.0
    }

    pub(crate) fn into_parts(self) -> (Uuid, Vec<u8>) {
        (self.id.0, self.payload)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn enforces_batch_invariants() {
        assert!(matches!(
            BatchId::try_from(Uuid::nil()),
            Err(BatchError::NilId)
        ));

        let id = BatchId::try_from(Uuid::from_u128(1)).unwrap();
        assert!(matches!(
            Batch::new(id, vec![]),
            Err(BatchError::EmptyPayload)
        ));
        assert!(Batch::new(id, vec![0; MAX_PAYLOAD_BYTES]).is_ok());
        assert!(matches!(
            Batch::new(id, vec![0; MAX_PAYLOAD_BYTES + 1]),
            Err(BatchError::PayloadTooLarge)
        ));
    }
}
