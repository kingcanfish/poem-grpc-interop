fn main() -> std::io::Result<()> {
    // Downloaded by `setup.sh`.
    let protos = "../build/proto";
    println!("cargo::rerun-if-changed={protos}");
    poem_grpc_build::compile_protos(&[format!("{protos}/grpc/testing/test.proto")], &[protos])
}
