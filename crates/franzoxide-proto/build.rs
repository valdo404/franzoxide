use std::path::PathBuf;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../proto");
    let protos = [
        root.join("franzoxide/plugin/v1/plugin.proto"),
        root.join("franzoxide/admin/v1/admin.proto"),
    ];
    for p in &protos {
        println!("cargo:rerun-if-changed={}", p.display());
    }
    // Use a vendored protoc unless the caller provides one: no system dependency.
    if std::env::var_os("PROTOC").is_none() {
        // SAFETY: build scripts are single threaded.
        unsafe { std::env::set_var("PROTOC", protoc_bin_vendored::protoc_bin_path()?) };
    }
    let out = PathBuf::from(std::env::var("OUT_DIR")?);
    tonic_prost_build::configure()
        .file_descriptor_set_path(out.join("franzoxide_descriptor.bin"))
        .compile_protos(&protos, &[root])?;
    Ok(())
}
