use std::time::Duration;

use anyhow::{Result, anyhow, ensure};
use tokio::time::timeout;
use tonic::transport::{ClientTlsConfig, Endpoint};
use uuid::Uuid;

mod proto {
    tonic::include_proto!("cargowatch.ingest.v1");
}

use proto::{Batch, Receipt, Source, ingest_client::IngestClient};

const DELIVERY_TIMEOUT: Duration = Duration::from_secs(15);

pub async fn publish_audit(
    address: String,
    tls: ClientTlsConfig,
    batch_id: Uuid,
    payload: Vec<u8>,
) -> Result<Receipt> {
    let endpoint = Endpoint::from_shared(address).map_err(|_| anyhow!("invalid gRPC endpoint"))?;
    ensure!(
        endpoint.uri().scheme_str() == Some("https") && endpoint.uri().host().is_some(),
        "gRPC endpoint must be an HTTPS address"
    );
    let endpoint = endpoint
        .tls_config(tls)
        .map_err(|_| anyhow!("invalid gRPC TLS configuration"))?;

    let id = batch_id.to_string();
    let batch = Batch {
        id: id.clone(),
        source: Source::KubernetesAudit.into(),
        payload,
    };

    let receipt = timeout(DELIVERY_TIMEOUT, async {
        let channel = endpoint
            .connect()
            .await
            .map_err(|_| anyhow!("could not connect to the gRPC endpoint"))?;
        let mut client = IngestClient::new(channel);
        let mut stream = client
            .stream(tokio_stream::once(batch))
            .await
            .map_err(|error| anyhow!("gRPC stream failed ({:?})", error.code()))?
            .into_inner();
        stream
            .message()
            .await
            .map_err(|error| anyhow!("gRPC receipt failed ({:?})", error.code()))?
            .ok_or_else(|| anyhow!("gRPC stream closed before returning a receipt"))
    })
    .await
    .map_err(|_| anyhow!("timed out waiting for the CargoWatch receipt"))??;

    ensure!(receipt.id == id, "receipt batch ID does not match");
    Ok(receipt)
}
