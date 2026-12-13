//! Generates the gRPC service of teatro links.

fn main() -> Result<(), Box<dyn core::error::Error>> {
    let mut config = tonic_prost_build::Config::new();
    config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    tonic_prost_build::configure()
        .bytes(".")
        .compile_with_config(config, &["proto/teatro/link/v1/link.proto"], &["proto"])?;
    Ok(())
}
