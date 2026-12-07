fn main() -> Result<(), Box<dyn std::error::Error>> {
    tonic_build::configure()
        .build_server(false)
        .compile_protos(&["../../proto/airdb.proto"], &["../../proto"])?;
    Ok(())
}
