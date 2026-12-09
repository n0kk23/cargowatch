use std::fs::File;
use std::io::{self, Read};
use std::net::SocketAddr;
use std::path::PathBuf;

use clap::Parser;
use thiserror::Error;
use uuid::Uuid;

use crate::audit::batch::{Batch, BatchError, MAX_PAYLOAD_BYTES};

#[derive(Parser)]
#[command(about = "Deliver Kubernetes Audit v1 EventLists to CargoWatch")]
pub(crate) struct Args {
    /// HTTPS address of the gRPC ingest service
    #[arg(long)]
    pub(crate) endpoint: String,

    /// CA certificate used to verify the CargoWatch server
    #[arg(long)]
    pub(crate) ca: PathBuf,

    /// Agent certificate chain in PEM format
    #[arg(long)]
    pub(crate) cert: PathBuf,

    /// Agent private key in PEM format
    #[arg(long)]
    pub(crate) key: PathBuf,

    /// Kubernetes Audit v1 EventList file
    #[arg(long, required_unless_present = "listen", conflicts_with = "listen")]
    payload: Option<PathBuf>,

    /// UUID to reuse when resending the same payload
    #[arg(long, required_unless_present = "listen", conflicts_with = "listen")]
    batch_id: Option<Uuid>,

    /// Listen address of the Kubernetes Audit HTTP webhook
    #[arg(long)]
    listen: Option<SocketAddr>,
}

pub(crate) enum Input {
    File(Batch),
    Webhook(SocketAddr),
}

#[derive(Debug, Error)]
pub(crate) enum InputError {
    #[error("could not read the Audit EventList file")]
    AuditFile(#[from] io::Error),
    #[error(transparent)]
    Batch(#[from] BatchError),
    #[error("payload path and batch ID are required for file delivery")]
    MissingFileArguments,
}

impl Args {
    pub(crate) fn input(&self) -> Result<Input, InputError> {
        if let Some(address) = self.listen {
            return Ok(Input::Webhook(address));
        }
        let (Some(path), Some(id)) = (&self.payload, self.batch_id) else {
            return Err(InputError::MissingFileArguments);
        };
        let id = id.try_into()?;
        let mut payload = Vec::new();
        File::open(path)?
            .take(MAX_PAYLOAD_BYTES as u64 + 1)
            .read_to_end(&mut payload)?;
        Ok(Input::File(Batch::new(id, payload)?))
    }
}
