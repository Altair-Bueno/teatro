//! Tells the fixtures where cargo's target directory is, so that what a
//! killed test leaves behind is removed by `cargo clean`.

fn main() -> Result<(), Box<dyn core::error::Error>> {
    println!("cargo::rerun-if-changed=build.rs");
    println!("cargo::rerun-if-env-changed=CARGO_TARGET_DIR");
    println!("cargo::rerun-if-env-changed=CARGO_BUILD_TARGET_DIR");
    let metadata = cargo_metadata::MetadataCommand::new().no_deps().exec()?;
    let scratch = metadata.target_directory.join("tmp").join("teatro");
    println!("cargo::rustc-env=TEATRO_FIXTURES_SCRATCH={scratch}");
    Ok(())
}
