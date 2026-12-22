fn main() {
    println!("cargo:rerun-if-changed=src/bridge.c");
    println!("cargo:rerun-if-changed=vendor/valkey/valkeymodule.h");
    cc::Build::new()
        .file("src/bridge.c")
        .include("vendor/valkey")
        .flag_if_supported("-std=gnu11")
        .compile("bifrost_bridge");
}
