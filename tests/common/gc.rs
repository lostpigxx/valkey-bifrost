use std::io::{BufRead, BufReader, Write};
use std::process::{Command, Stdio};
use tikv_client::{TimestampExt, TransactionClient};

pub async fn advance(script: &str) {
    let mut child = Command::new("python3")
        .args([script, "gc"])
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut line = String::new();
    let mut reader = BufReader::new(child.stdout.take().unwrap());
    reader.read_line(&mut line).unwrap();
    let endpoint = line.trim().parse::<std::net::SocketAddr>().unwrap();
    assert!(endpoint.ip().is_loopback());
    let client = TransactionClient::new(vec![endpoint.to_string()])
        .await
        .unwrap();
    let ts = client.current_timestamp().await.unwrap();
    let version = ts.version();
    assert!(client.gc(ts).await.unwrap());
    assert_eq!(client.gc_safe_point().await.unwrap(), version);
    writeln!(child.stdin.take().unwrap(), "advanced").unwrap();
    for message in reader.lines() {
        println!("{}", message.unwrap());
    }
    assert!(child.wait().unwrap().success());
}
