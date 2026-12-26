//! One barrier per disposable test process. Never enabled in default builds.
use std::env;
use std::path::PathBuf;
use std::time::Duration;

pub fn selected(name: &str) -> bool {
    env::var("BIFROST_TEST_GATE").as_deref() == Ok(name)
}

pub fn pending(store: u64) {
    let dir = PathBuf::from(env::var_os("BIFROST_TEST_DIR").expect("missing gate directory"));
    let _ = std::fs::File::create_new(dir.join(format!("pending-{store}")));
}

pub async fn pause(name: &str) -> bool {
    if !selected(name) {
        return false;
    }
    let dir = PathBuf::from(env::var_os("BIFROST_TEST_DIR").expect("missing gate directory"));
    let marker = dir.join("reached");
    if let Err(e) = std::fs::File::create_new(marker) {
        if e.kind() == std::io::ErrorKind::AlreadyExists {
            return false;
        }
        panic!("test barrier: {e}");
    }
    while !dir.join("resume").exists() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    true
}
