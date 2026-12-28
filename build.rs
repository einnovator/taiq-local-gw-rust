fn main() {
    let protoc = protoc_bin_vendored::protoc_bin_path().expect("vendored protoc");
    unsafe { std::env::set_var("PROTOC", protoc); }
    tonic_prost_build::configure()
        .compile_protos(&["proto/bridge.proto"], &["proto"])
        .expect("compile bridge proto");
}
