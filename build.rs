fn main() {
    tonic_build::compile_protos("proto/GRPCDistributedSystem.proto")
        .expect("Failed to compile protos");
}
