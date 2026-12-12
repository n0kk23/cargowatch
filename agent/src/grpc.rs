use std::fs;
use std::io;
use std::path::Path;
use std::time::Duration;

use thiserror::Error;
use tokio::time::{error::Elapsed, timeout};
use tonic::transport::{self, Certificate, Channel, ClientTlsConfig, Endpoint, Identity};
use tonic::{Code, Status};
use uuid::Uuid;
use x509_parser::extensions::GeneralName;
use x509_parser::pem::parse_x509_pem;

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
const AGENT_URI_PREFIX: &str = "urn:cargowatch:agent:";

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
    #[error(
        "agent certificate must contain exactly one canonical CargoWatch agent UUID in its URI SAN"
    )]
    InvalidAgentIdentity,
    #[error("gRPC stream failed ({0:?})")]
    Stream(Code),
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
        Self::Stream(status.code())
    }
}

fn agent_identity(certificate: &[u8]) -> Result<Uuid, GrpcError> {
    let (_, pem) = parse_x509_pem(certificate).map_err(|_| GrpcError::InvalidAgentIdentity)?;
    if pem.label != "CERTIFICATE" {
        return Err(GrpcError::InvalidAgentIdentity);
    }
    let certificate = pem
        .parse_x509()
        .map_err(|_| GrpcError::InvalidAgentIdentity)?;
    let san = certificate
        .subject_alternative_name()
        .map_err(|_| GrpcError::InvalidAgentIdentity)?
        .ok_or(GrpcError::InvalidAgentIdentity)?;
    let mut uris = san
        .value
        .general_names
        .iter()
        .filter_map(|name| match name {
            GeneralName::URI(uri) => Some(*uri),
            _ => None,
        });
    let raw = uris
        .next()
        .and_then(|uri| uri.strip_prefix(AGENT_URI_PREFIX))
        .ok_or(GrpcError::InvalidAgentIdentity)?;
    let id = Uuid::parse_str(raw).map_err(|_| GrpcError::InvalidAgentIdentity)?;
    if uris.next().is_some() || id.is_nil() || id.to_string() != raw {
        return Err(GrpcError::InvalidAgentIdentity);
    }
    Ok(id)
}

pub(crate) struct GrpcPublisher {
    pub(crate) agent_id: Uuid,
    channel: Channel,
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
        let agent_id = agent_identity(&certificate)?;
        let key = Secret::new(fs::read(key).map_err(GrpcError::KeyFile)?);
        let tls = ClientTlsConfig::new()
            .ca_certificate(Certificate::from_pem(ca))
            .identity(Identity::from_pem(certificate, key.reveal()));

        let endpoint = Endpoint::from_shared(address).map_err(|_| GrpcError::InvalidEndpoint)?;
        if endpoint.uri().scheme_str() != Some("https") || endpoint.uri().host().is_none() {
            return Err(GrpcError::InvalidEndpoint);
        }
        Ok(Self {
            agent_id,
            channel: endpoint.tls_config(tls)?.connect_lazy(),
        })
    }

    async fn publish_once(&self, batch: proto::Batch) -> Result<proto::Receipt, GrpcError> {
        timeout(ATTEMPT_TIMEOUT, async {
            let mut client = IngestClient::new(self.channel.clone());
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
        let source = match source {
            Source::KubernetesAudit => proto::Source::KubernetesAudit,
            Source::Hubble => proto::Source::CiliumHubble,
            Source::Tetragon => proto::Source::Tetragon,
            Source::DeploymentChange => proto::Source::KubernetesDeploymentChange,
        };
        let receipt = self
            .publish_once(proto::Batch {
                id: id.to_string(),
                source: source.into(),
                payload: payload.into(),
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
    use super::*;

    #[test]
    fn test_rejects_an_invalid_agent_certificate() {
        assert!(matches!(
            agent_identity(b"invalid"),
            Err(GrpcError::InvalidAgentIdentity)
        ));
    }
}
