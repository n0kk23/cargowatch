use std::error::Error as StdError;
use std::fs;
use std::io;
use std::path::Path;
use std::time::Duration;

use backon::{ExponentialBuilder, Retryable};
use thiserror::Error;
use tokio::time::{error::Elapsed, timeout};
use tonic::transport::{self, Certificate, ClientTlsConfig, Endpoint, Identity};
use tonic::{Code, Status};
use uuid::Uuid;

use crate::ingest::batch::{Batch, Source};
use crate::ingest::delivery::{Publisher, Receipt};
use crate::secret::Secret;

#[expect(
    clippy::doc_markdown,
    clippy::trivially_copy_pass_by_ref,
    reason = "Prost and tonic generate the documentation and signatures in this module"
)]
mod proto {
    tonic::include_proto!("cargowatch.ingest.v1");
}

use proto::ingest_client::IngestClient;

const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(15);
const RETRY_BACKOFF: ExponentialBuilder = ExponentialBuilder::new()
    .with_min_delay(Duration::from_millis(250))
    .with_max_times(2);

#[derive(Debug, Error)]
pub(crate) enum GrpcError {
    #[error("could not read the CA certificate")]
    CaFile(#[source] io::Error),
    #[error("could not read the agent certificate")]
    CertificateFile(#[source] io::Error),
    #[error("could not read the agent private key")]
    KeyFile(#[source] io::Error),
    #[error("gRPC endpoint must be an HTTPS address")]
    InvalidEndpoint,
    #[error("could not establish the gRPC connection")]
    Transport(#[from] transport::Error),
    #[error("gRPC stream failed ({code:?})")]
    Stream { code: Code, disconnected: bool },
    #[error("timed out waiting for the CargoWatch receipt")]
    Timeout(#[from] Elapsed),
    #[error("gRPC stream closed before returning a receipt")]
    MissingReceipt,
    #[error("gRPC receipt contains an invalid batch ID")]
    InvalidReceiptId(#[from] uuid::Error),
    #[error("gRPC receipt batch ID is not a canonical UUID")]
    NonCanonicalReceiptId,
}

impl From<Status> for GrpcError {
    fn from(status: Status) -> Self {
        Self::Stream {
            code: status.code(),
            disconnected: network_interrupted(&status),
        }
    }
}

impl GrpcError {
    fn is_retryable(&self) -> bool {
        match self {
            Self::Timeout(_)
            | Self::MissingReceipt
            | Self::Stream {
                code: Code::Unavailable | Code::DeadlineExceeded,
                ..
            }
            | Self::Stream {
                code: Code::Unknown | Code::Internal | Code::Cancelled,
                disconnected: true,
            } => true,
            Self::Transport(error) => network_interrupted(error),
            _ => false,
        }
    }
}

fn network_interrupted(error: &dyn StdError) -> bool {
    let mut cause = error.source();
    while let Some(error) = cause {
        if let Some(error) = error.downcast_ref::<io::Error>() {
            return matches!(
                error.kind(),
                io::ErrorKind::ConnectionRefused
                    | io::ErrorKind::ConnectionReset
                    | io::ErrorKind::ConnectionAborted
                    | io::ErrorKind::BrokenPipe
                    | io::ErrorKind::HostUnreachable
                    | io::ErrorKind::NetworkUnreachable
                    | io::ErrorKind::TimedOut
                    | io::ErrorKind::UnexpectedEof
            );
        }
        cause = error.source();
    }
    false
}

pub(crate) struct GrpcPublisher {
    endpoint: Endpoint,
}

impl GrpcPublisher {
    pub(crate) fn from_pem_files(
        address: String,
        ca: &Path,
        certificate: &Path,
        key: &Path,
    ) -> Result<Self, GrpcError> {
        let ca = fs::read(ca).map_err(GrpcError::CaFile)?;
        let certificate = fs::read(certificate).map_err(GrpcError::CertificateFile)?;
        let key = Secret::new(fs::read(key).map_err(GrpcError::KeyFile)?);
        let tls = ClientTlsConfig::new()
            .ca_certificate(Certificate::from_pem(ca))
            .identity(Identity::from_pem(certificate, key.reveal()));

        let endpoint = Endpoint::from_shared(address).map_err(|_| GrpcError::InvalidEndpoint)?;
        if endpoint.uri().scheme_str() != Some("https") || endpoint.uri().host().is_none() {
            return Err(GrpcError::InvalidEndpoint);
        }
        Ok(Self {
            endpoint: endpoint.tls_config(tls)?,
        })
    }

    async fn publish_once(&self, batch: proto::Batch) -> Result<proto::Receipt, GrpcError> {
        timeout(ATTEMPT_TIMEOUT, async {
            let channel = self.endpoint.connect().await?;
            let mut client = IngestClient::new(channel);
            client
                .stream(tokio_stream::once(batch))
                .await?
                .into_inner()
                .message()
                .await?
                .ok_or(GrpcError::MissingReceipt)
        })
        .await?
    }
}

impl Publisher for GrpcPublisher {
    type Error = GrpcError;

    async fn publish(&self, batch: Batch) -> Result<Receipt, GrpcError> {
        let Batch {
            source,
            id,
            payload,
        } = batch;
        let (source, backoff) = match source {
            Source::KubernetesAudit => (proto::Source::KubernetesAudit, RETRY_BACKOFF),
            Source::Tetragon => (proto::Source::Tetragon, RETRY_BACKOFF.without_max_times()),
            Source::DeploymentChange => (
                proto::Source::KubernetesDeploymentChange,
                RETRY_BACKOFF.without_max_times(),
            ),
        };
        let batch = proto::Batch {
            id: id.to_string(),
            source: source.into(),
            payload: payload.into(),
        };

        let receipt = (|| self.publish_once(batch.clone()))
            .retry(backoff)
            .when(GrpcError::is_retryable)
            .notify(|error, delay| {
                tracing::warn!(
                    batch_id = %id,
                    error = %error,
                    delay_ms = delay.as_millis(),
                    "Retrying batch delivery"
                );
            })
            .await?;

        let batch_id = Uuid::parse_str(&receipt.id)?;
        if batch_id.to_string() != receipt.id {
            return Err(GrpcError::NonCanonicalReceiptId);
        }
        Ok(Receipt {
            batch_id,
            duplicate: receipt.duplicate,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    #[test]
    fn test_retries_only_transient_stream_failures() {
        for code in [Code::Unavailable, Code::DeadlineExceeded] {
            assert!(GrpcError::from(Status::new(code, "")).is_retryable());
        }
        for code in [
            Code::InvalidArgument,
            Code::Unauthenticated,
            Code::PermissionDenied,
            Code::Unknown,
        ] {
            assert!(!GrpcError::from(Status::new(code, "")).is_retryable());
        }
        assert!(GrpcError::MissingReceipt.is_retryable());

        let mut interrupted = Status::unknown("");
        interrupted.set_source(Arc::new(io::Error::from(io::ErrorKind::UnexpectedEof)));
        assert!(GrpcError::from(interrupted).is_retryable());
    }
}
