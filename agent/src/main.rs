mod ingest;

use std::fs::{self, File};
use std::io::Read;
use std::path::PathBuf;
use std::process::ExitCode;

use anyhow::{Result, anyhow, ensure};
use clap::Parser;
use tonic::transport::{Certificate, ClientTlsConfig, Identity};
use uuid::Uuid;

const MAX_AUDIT_PAYLOAD_BYTES: usize = 900_000;

#[derive(Parser)]
#[command(about = "Send a Kubernetes Audit v1 EventList to CargoWatch")]
struct Args {
    /// HTTPS address of the gRPC ingest service
    #[arg(long)]
    endpoint: String,

    /// CA certificate used to verify the CargoWatch server
    #[arg(long)]
    ca: PathBuf,

    /// Agent certificate chain in PEM format
    #[arg(long)]
    cert: PathBuf,

    /// Agent private key in PEM format
    #[arg(long)]
    key: PathBuf,

    /// Kubernetes Audit v1 EventList file
    #[arg(long)]
    payload: PathBuf,

    /// UUID to reuse when resending the same payload
    #[arg(long)]
    batch_id: Uuid,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    match send_audit(Args::parse()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("CargoWatch agent: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn send_audit(args: Args) -> Result<()> {
    ensure!(!args.batch_id.is_nil(), "batch ID must be a non-nil UUID");

    let file = File::open(&args.payload)
        .map_err(|_| anyhow!("could not open the Audit EventList file"))?;
    let mut payload = Vec::new();
    file.take(MAX_AUDIT_PAYLOAD_BYTES as u64 + 1)
        .read_to_end(&mut payload)
        .map_err(|_| anyhow!("could not read the Audit EventList file"))?;
    ensure!(!payload.is_empty(), "Audit EventList file is empty");
    ensure!(
        payload.len() <= MAX_AUDIT_PAYLOAD_BYTES,
        "Audit EventList file exceeds {MAX_AUDIT_PAYLOAD_BYTES} bytes"
    );

    let ca = fs::read(&args.ca).map_err(|_| anyhow!("could not read the CA certificate"))?;
    let cert = fs::read(&args.cert).map_err(|_| anyhow!("could not read the agent certificate"))?;
    let key = fs::read(&args.key).map_err(|_| anyhow!("could not read the agent private key"))?;
    let tls = ClientTlsConfig::new()
        .ca_certificate(Certificate::from_pem(ca))
        .identity(Identity::from_pem(cert, key));

    let receipt = ingest::publish_audit(args.endpoint, tls, args.batch_id, payload).await?;
    println!("batch_id={} duplicate={}", receipt.id, receipt.duplicate);
    Ok(())
}
