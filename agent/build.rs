use std::env;
use std::error::Error;
use std::path;

fn main() -> Result<(), Box<dyn Error>> {
    const PROTO_ENV: &str = "CARGOWATCH_INGEST_PROTO";
    println!("cargo:rerun-if-env-changed={PROTO_ENV}");

    let source = env::var_os(PROTO_ENV)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| format!("{PROTO_ENV} must point to ingest.proto"))?;
    let proto_file = path::absolute(source)?;
    let include_dir = proto_file
        .parent()
        .ok_or_else(|| format!("{PROTO_ENV} must point to a file"))?;
    println!("cargo:rerun-if-changed={}", proto_file.display());

    let mut config = tonic_prost_build::Config::new();
    config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    config.type_attribute(
        ".cargowatch.ingest.v1.AcceptedBatch",
        "#[allow(dead_code, reason = \"JetStream envelope used only by the backend\")]",
    );
    tonic_prost_build::configure()
        .build_server(false)
        .compile_with_config(config, &[proto_file.as_path()], &[include_dir])?;

    Ok(())
}
