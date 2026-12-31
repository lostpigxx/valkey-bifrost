//! Raw API-v1 TxnKV fixtures. Launch via tests/v1_p4_scan.py, never a supplied PD.
#![cfg(feature = "scan-probe")]

use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::process::{Child, ChildStdout, Command, Stdio};
use std::time::Duration;
use tikv_client::{
    scan_probe, Config, Error, KvPair, Timestamp, TimestampExt, TransactionClient as Client,
    TransactionOptions,
};
use tokio::time::{sleep, timeout};

type Result<T> = std::result::Result<T, Box<Error>>;
const PAGE: u32 = 8;
const EXPIRED: &str = "expired scan";

struct Cluster {
    child: Child,
    output: BufReader<ChildStdout>,
    pd: String,
}

impl Cluster {
    fn start() -> Self {
        let mut child = Command::new("python3")
            .args(["-Bu", "tests/v1_p4_scan.py", "serve"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let output = BufReader::new(child.stdout.take().unwrap());
        let mut db = Self {
            child,
            output,
            pd: String::new(),
        };
        db.pd = db.line();
        assert!(db
            .pd
            .parse::<std::net::SocketAddr>()
            .unwrap()
            .ip()
            .is_loopback());
        db
    }

    fn line(&mut self) -> String {
        let mut line = String::new();
        assert_ne!(self.output.read_line(&mut line).unwrap(), 0);
        line.trim().to_owned()
    }

    fn split(&mut self) {
        writeln!(self.child.stdin.as_mut().unwrap(), "split").unwrap();
        assert_eq!(self.line(), "split");
    }

    async fn client(&self) -> Client {
        Client::new_with_config(
            vec![self.pd.clone()],
            Config::default().with_grpc_max_decoding_message_size(17 << 20),
        )
        .await
        .unwrap()
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        drop(self.child.stdin.take());
        let status = self.child.wait();
        if !std::thread::panicking() {
            assert!(status.unwrap().success());
        }
    }
}

fn fixture() -> Vec<KvPair> {
    // Page ends on 01 06. Its immediate successor is also a real key.
    // 04..06 is empty. Include the exact 08 boundary and an empty value.
    let keys: &[&[u8]] = &[
        &[1],
        &[1, 0],
        &[1, 1],
        &[1, 2],
        &[1, 3],
        &[1, 4],
        &[1, 5],
        &[1, 6],
        &[1, 6, 0],
        &[1, 0x80],
        &[1, 0xff],
        &[2],
        &[2, 0],
        &[2, 0, 0],
        &[2, 1],
        &[2, 2],
        &[2, 3],
        &[2, 4],
        &[2, 5],
        &[3],
        &[6],
        &[7, 0xff],
        &[8],
        &[8, 0],
        &[8, 0xff],
    ];
    keys.iter()
        .enumerate()
        .map(|(i, k)| KvPair::new(k.to_vec(), vec![i as u8; i]))
        .collect()
}

async fn committed_locks(
    db: &Cluster,
    writer: &Client,
    rows: &[KvPair],
    limited: bool,
) -> Result<()> {
    // Three secondaries in the last Region. Two primaries share one Region,
    // the third is in another. The second run must see the new values.
    let gate = PathBuf::from(std::env::var_os("BIFROST_TEST_DIR").unwrap());
    let reader = db.client().await;
    if limited {
        reader.probe_single_route().await;
    }
    let mut secondary = rows[rows.len() - 3..].to_vec();
    if !limited {
        for row in &mut secondary {
            row.value_mut().push(0);
        }
    }
    let mut tasks = Vec::new();
    for (i, primary) in [0, 11, 1].into_iter().enumerate() {
        let mut tx = writer.begin_optimistic().await?;
        for KvPair(k, v) in [&rows[primary], &secondary[i]] {
            tx.put(k.clone(), v.clone()).await?;
        }
        let task = tokio::spawn(async move { tx.commit().await });
        timeout(Duration::from_secs(10), async {
            while !gate.join("reached").exists() {
                assert!(!task.is_finished(), "writer missed primary barrier");
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        if i + 1 < secondary.len() {
            // Re-arm the private barrier. All commits wait for the same resume file.
            std::fs::rename(
                gate.join("reached"),
                gate.join(format!("held-{limited}-{i}")),
            )
            .unwrap();
        }
        tasks.push(task);
    }
    let ts = reader.current_timestamp().await?;
    scan_probe::begin();
    let result = reader.probe_page(ts.clone(), vec![8]..vec![9], PAGE).await;
    let tail = reader.probe_page(ts, vec![8, 0xff, 0]..vec![9], PAGE).await;
    let stats = scan_probe::finish();
    let routes = reader.probe_routes().await;
    std::fs::File::create_new(gate.join("resume")).unwrap();
    for task in tasks {
        task.await.unwrap()?;
    }
    println!("committed secondaries limited={limited} {routes:?} {stats:?}");
    assert_eq!(result?.1, secondary);
    assert!(tail?.1.is_empty());
    assert!(stats.locks >= 3 && stats.calls > 2);
    if limited {
        assert_eq!((routes.peak, routes.remaining), (1, 0));
        assert!(routes.lookups >= 4);
    } else {
        assert_eq!((routes.peak, routes.remaining), (3, 2));
        assert_eq!(routes.lookups, 3);
        for file in ["resume", "reached"] {
            std::fs::rename(gate.join(file), gate.join(format!("control-{file}"))).unwrap();
        }
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Mode {
    Shared,
    Fresh,
    Region,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Change {
    None,
    Split,
    Expire,
}

async fn valid(reader: &Client, ts: &Timestamp) -> Result<()> {
    if ts.version() <= reader.gc_safe_point().await? {
        return Err(Error::StringError(EXPIRED.into()).into());
    }
    Ok(())
}

// Consume a page only under the original GC fence. The fixture is the
// independent oracle. No result stream or visited-key set is accumulated.
async fn verify(
    db: &mut Cluster,
    writer: &Client,
    ts: &Timestamp,
    expected: &[KvPair],
    mode: Mode,
    change: Change,
) -> Result<(usize, scan_probe::Routes)> {
    let reader = db.client().await;
    if mode == Mode::Region {
        reader.probe_single_route().await;
    }
    valid(&reader, ts).await?;
    let snapshot = || reader.snapshot(ts.clone(), TransactionOptions::new_optimistic());
    let mut shared = snapshot();
    let mut start = vec![1];
    let stop = vec![9];
    let mut n = 0;
    let mut pages = 0;
    while start < stop {
        let range = start.clone()..stop.clone();
        let (end, rows) = match mode {
            Mode::Region => reader.probe_page(ts.clone(), range, PAGE).await?,
            Mode::Shared | Mode::Fresh => {
                if mode == Mode::Fresh {
                    shared = snapshot();
                }
                (stop.clone(), shared.scan(range, PAGE).await?.collect())
            }
        };
        pages += 1;
        assert!(start < end && end <= stop && rows.len() <= PAGE as usize);
        if rows.is_empty() {
            start = end;
        } else {
            for row in rows {
                let key: Vec<u8> = row.key().clone().into();
                assert!(start <= key && key < end);
                assert_eq!(expected.get(n), Some(&row));
                n += 1;
                start = key;
                start.push(0);
            }
        }
        if pages == 1 {
            assert_eq!(n, PAGE as usize);
            match change {
                Change::None => {}
                Change::Split => {
                    db.split();
                    let mut tx = writer.begin_optimistic().await?;
                    tx.put(vec![1, 6, 0], b"changed".to_vec()).await?;
                    tx.delete(vec![1, 0x80]).await?;
                    tx.put(vec![5], b"new".to_vec()).await?;
                    tx.commit().await?;
                }
                Change::Expire => assert!(writer.gc(ts.clone()).await?),
            }
        }
        valid(&reader, ts).await?;
    }
    assert_eq!(n, expected.len());
    Ok((pages, reader.probe_routes().await))
}

async fn experiment() -> Result<()> {
    let mut db = Cluster::start();
    let writer = db.client().await;
    let expected = fixture();
    committed_locks(&db, &writer, &expected, false).await?;
    committed_locks(&db, &writer, &expected, true).await?;
    let mut tx = writer.begin_optimistic().await?;
    for KvPair(k, v) in &expected[1..expected.len() - 1] {
        tx.put(k.clone(), v.clone()).await?;
    }
    for outside in [0, 9] {
        tx.put(vec![outside], vec![outside]).await?;
    }
    tx.commit().await?;
    let ts = writer.current_timestamp().await?;
    // Finish any pending secondary resolutions before the three controls.
    let mut initial = writer.snapshot(ts.clone(), TransactionOptions::new_optimistic());
    for KvPair(k, v) in &expected {
        assert_eq!(initial.get(k.clone()).await?.as_ref(), Some(v));
    }
    drop(initial);
    let bytes: usize = expected
        .iter()
        .map(|KvPair(k, v)| k.as_ref().len() + v.len())
        .sum();
    println!("fixture rows={} bytes={bytes}", expected.len());
    for (mode, change) in [
        (Mode::Shared, Change::None),
        (Mode::Fresh, Change::None),
        (Mode::Region, Change::None),
        (Mode::Region, Change::Split),
    ] {
        scan_probe::begin();
        let (pages, routes) = verify(&mut db, &writer, &ts, &expected, mode, change).await?;
        let stats = scan_probe::finish();
        println!("{mode:?} {change:?} pages={pages} routes={routes:?} {stats:?}");
        match mode {
            Mode::Shared | Mode::Fresh => {
                assert!(stats.rows > expected.len());
                assert_eq!((routes.peak, routes.remaining), (5, 5));
                if mode == Mode::Shared {
                    assert_eq!(stats.cache_bytes, bytes);
                } else {
                    assert!(stats.cache_bytes > 0 && stats.cache_bytes < bytes);
                }
            }
            Mode::Region => {
                assert_eq!(stats.cache_bytes, 0);
                assert_eq!(stats.peak, 1);
                assert_eq!(stats.rows, expected.len());
                assert_eq!((routes.peak, routes.remaining), (1, 0));
                if change == Change::Split {
                    assert!(stats.epoch_errors > 0);
                } else {
                    assert_eq!(stats.calls, pages);
                }
            }
        }
    }
    let now = writer.current_timestamp().await?;
    let mut latest = writer.snapshot(now, TransactionOptions::new_optimistic());
    assert_eq!(latest.get(vec![1, 6, 0]).await?, Some(b"changed".to_vec()));
    assert_eq!(latest.get(vec![1, 0x80]).await?, None);
    assert_eq!(latest.get(vec![5]).await?, Some(b"new".to_vec()));
    let expired = verify(
        &mut db,
        &writer,
        &ts,
        &expected,
        Mode::Region,
        Change::Expire,
    )
    .await;
    assert!(matches!(*expired.unwrap_err(), Error::StringError(s) if s == EXPIRED));
    println!("post-snapshot changes confirmed, expired after first page rejected");
    Ok(())
}

#[tokio::test]
#[ignore = "run python3 -B tests/v1_p4_scan.py with disposable PD/TiKV"]
async fn same_timestamp() {
    assert!(tikv_client::test_gate::selected("primary"));
    timeout(Duration::from_secs(120), experiment())
        .await
        .unwrap()
        .unwrap();
}
