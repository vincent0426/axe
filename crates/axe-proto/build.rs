#![allow(clippy::disallowed_methods, reason = "build script writing into OUT_DIR")]

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let protos = [
        "../../proto/process/v1/process.proto",
        "../../proto/watcher/v1/watcher.proto",
        "../../proto/axe/v1/axe.proto",
        "../../proto/ateenv/v1alpha/guest.proto",
    ];
    for p in &protos {
        println!("cargo:rerun-if-changed={p}");
    }
    let fds = protox::compile(protos, ["../../proto"])?;
    let out = std::path::PathBuf::from(std::env::var("OUT_DIR")?);
    std::fs::write(out.join("descriptor.bin"), prost::Message::encode_to_vec(&fds))?;
    tonic_prost_build::configure().bytes(".").compile_fds(fds)?;
    Ok(())
}
