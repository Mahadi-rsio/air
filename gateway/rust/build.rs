fn main() -> Result<(), Box<dyn std::error::Error>> {
    tonic_build::configure()
        .build_server(true)
        .compile_protos(
            &[
                "../../proto/airdb.proto",
                "../../proto/readengine.proto",
                "../../proto/pageserver.proto",
            ],
            &["../../proto"],
        )?;
    Ok(())
}
