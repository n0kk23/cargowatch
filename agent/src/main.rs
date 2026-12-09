mod audit;
mod cli;
mod grpc;
mod webhook;

use std::io;
use std::process::ExitCode;

use clap::Parser;
use thiserror::Error;

use audit::delivery::{DeliveryError, deliver};
use cli::{Args, Input, InputError};
use grpc::{GrpcError, GrpcPublisher};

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
            tracing::error!(error = %error, "Audit delivery failed");
            ExitCode::FAILURE
        }
    }
}

async fn run(args: Args) -> Result<(), RunError> {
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
    }
    Ok(())
}
