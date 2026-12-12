mod cli;
mod deployment;
mod grpc;
mod hubble;
mod ingest;
mod secret;
mod tetragon;
mod webhook;

use std::convert::Infallible;
use std::io;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use thiserror::Error;

use cli::{Args, Input, InputError};
use grpc::{GrpcError, GrpcPublisher};
use ingest::delivery::{DeliveryError, SendError, Sender};
use ingest::spool::Spool;

#[derive(Debug, Error)]
enum RunError {
    #[error(transparent)]
    Input(#[from] InputError),
    #[error(transparent)]
    Grpc(#[from] GrpcError),
    #[error(transparent)]
    Queue(#[from] SendError<Infallible>),
    #[error(transparent)]
    Delivery(#[from] DeliveryError<GrpcError>),
    #[error("could not open the disk queue: {0}")]
    Spool(#[source] io::Error),
    #[error("timed out writing the batch to the disk queue")]
    QueueTimeout(#[from] tokio::time::error::Elapsed),
    #[error("the queued audit batch could not be found")]
    MissingBatch,
    #[error("could not run the audit webhook")]
    Webhook(#[from] io::Error),
    #[error(transparent)]
    Deployment(#[from] deployment::WatchError),
    #[error(transparent)]
    Export(#[from] ingest::export::CollectError),
}

#[tokio::main]
async fn main() -> ExitCode {
    let args = Args::parse();
    tracing_subscriber::fmt()
        .with_writer(io::stderr)
        .with_target(false)
        .init();

    match run(args).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!(error = %error, "CargoWatch agent failed");
            ExitCode::FAILURE
        }
    }
}

async fn run(mut args: Args) -> Result<(), RunError> {
    let input = args.input()?;
    let publisher =
        GrpcPublisher::from_pem_files(args.endpoint.clone(), &args.ca, &args.cert, &args.key)?;
    let spool = Spool::open(
        args.spool_dir
            .join(publisher.agent_id.to_string())
            .join(input.spool_name()),
        args.spool_max_bytes,
        args.endpoint,
    )
    .await
    .map_err(RunError::Spool)?;
    let sender = Arc::new(Sender::new(publisher, spool));
    if let Input::File(batch) = input {
        let id = tokio::time::timeout(Duration::from_secs(25), sender.send(batch)).await??;
        let receipt = sender.flush(id).await?.ok_or(RunError::MissingBatch)?;
        tracing::info!(batch_id = %id, duplicate = receipt.duplicate, "Audit batch accepted");
        return Ok(());
    }

    let replay_sender = Arc::clone(&sender);
    let replay = tokio::spawn(async move { replay_sender.replay_forever().await });
    let result = match input {
        Input::File(_) => Ok(()),
        Input::Webhook(address) => webhook::serve(address, sender)
            .await
            .map_err(RunError::from),
        Input::WatchDeployments(namespaces) => deployment::watch(namespaces, &sender)
            .await
            .map_err(RunError::from),
        Input::Hubble(path) => hubble::collect(&path, &sender)
            .await
            .map_err(RunError::from),
        Input::Tetragon(path) => tetragon::collect(&path, &sender)
            .await
            .map_err(RunError::from),
    };
    replay.abort();
    result
}
