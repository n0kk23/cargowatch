mod cli;
mod deployment;
mod grpc;
mod ingest;
mod secret;
mod tetragon;
mod webhook;

use std::io;
use std::process::ExitCode;

use clap::Parser;
use thiserror::Error;

use cli::{Args, Input, InputError};
use grpc::{GrpcError, GrpcPublisher};
use ingest::delivery::{DeliveryError, deliver};

#[derive(Debug, Error)]
enum RunError {
    #[error(transparent)]
    Input(#[from] InputError),
    #[error(transparent)]
    Grpc(#[from] GrpcError),
    #[error(transparent)]
    Delivery(#[from] DeliveryError<GrpcError>),
    #[error("could not run the audit webhook")]
    Webhook(#[from] io::Error),
    #[error(transparent)]
    Deployment(#[from] deployment::WatchError<GrpcError>),
    #[error(transparent)]
    Tetragon(#[from] tetragon::CollectError<GrpcError>),
}

#[tokio::main(flavor = "current_thread")]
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
    let publisher = GrpcPublisher::from_pem_files(args.endpoint, &args.ca, &args.cert, &args.key)?;
    match input {
        Input::File(batch) => {
            let receipt = deliver(&publisher, batch).await?;
            tracing::info!(
                batch_id = %receipt.batch_id,
                duplicate = receipt.duplicate,
                "Audit batch accepted"
            );
        }
        Input::Webhook(address) => webhook::serve(address, publisher).await?,
        Input::WatchDeployments(namespaces) => deployment::watch(namespaces, &publisher).await?,
        Input::Tetragon(path) => tetragon::collect(&path, &publisher).await?,
    }
    Ok(())
}
