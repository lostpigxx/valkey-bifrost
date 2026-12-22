// Compiled by matrix.py. RESP2, persistent connections, one outstanding request per client.
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::sync::Barrier;
use std::thread;
use std::time::{Duration, Instant};

fn command(parts: &[&str]) -> Vec<u8> {
    let mut buf = format!("*{}\r\n", parts.len());
    for part in parts {
        buf.push('$');
        buf.push_str(&format!("{}\r\n{}\r\n", part.len(), part));
    }
    buf.into_bytes()
}

fn connect(port: u16) -> BufReader<TcpStream> {
    let s = TcpStream::connect(("127.0.0.1", port)).unwrap();
    s.set_nodelay(true).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(12))).unwrap();
    BufReader::new(s)
}

fn random(state: &mut u64) -> usize {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    (*state >> 24) as usize
}

fn stats(name: &str, mut times: Vec<u64>) {
    if times.is_empty() {
        return;
    }
    times.sort_unstable();
    let n = times.len();
    let pct = |p: usize| times[(p * n).div_ceil(100) - 1] as f64 / 1000.0;
    let mean = times.iter().sum::<u64>() as f64 / n as f64 / 1000.0;
    print!(
        r#","{name}":{{"n":{n},"avg_us":{mean:.2},"p50_us":{:.2},"p99_us":{:.2}}}"#,
        pct(50),
        pct(99)
    );
}

fn main() {
    let args: Vec<_> = std::env::args().collect();
    let port = args[1].parse().unwrap();
    let clients: usize = args[2].parse().unwrap();
    let count: usize = args[3].parse().unwrap();
    let invalid = args[4] == "invalid";
    let incr = args[4] == "incr" || invalid;
    let reads: usize = if incr { 0 } else { args[4].parse().unwrap() };
    let keys: Vec<_> = io::stdin().lock().lines().map(|l| l.unwrap()).collect();
    assert!(clients > 0 && count > 0 && !keys.is_empty() && reads <= 100);
    let cmds: Vec<_> = keys
        .iter()
        .map(|key| {
            let write = |v: &str| {
                if incr {
                    command(&["BR.INCRBY", key, "1"])
                } else {
                    command(&["BR.SET", key, &v.repeat(256)])
                }
            };
            [command(&["BR.GET", key]), write("x"), write("y")]
        })
        .collect();
    let barrier = Barrier::new(clients);
    let streams: Vec<_> = (0..clients).map(|_| connect(port)).collect();
    let groups = thread::scope(|scope| {
        let jobs: Vec<_> = streams
            .into_iter()
            .enumerate()
            .map(|(i, mut c)| {
                let start = &barrier;
                let cmds = &cmds;
                scope.spawn(move || {
                    let mut rng = 0x34b7f9eeb13a7a15u64.wrapping_mul((i + 1) as u64);
                    let mut line = String::with_capacity(128);
                    let mut data = [0u8; 258];
                    let mut times = Vec::with_capacity(count);
                    start.wait();
                    let begin = Instant::now();
                    for _ in 0..count {
                        let idx = random(&mut rng) % cmds.len();
                        let read = random(&mut rng) % 100 < reads;
                        let bytes = &cmds[idx][if read { 0 } else { 1 + random(&mut rng) % 2 }];
                        line.clear();
                        let sent = Instant::now();
                        c.get_mut().write_all(bytes).unwrap();
                        c.read_line(&mut line).unwrap();
                        let number = if read {
                            assert_eq!(line, "$256\r\n");
                            c.read_exact(&mut data).unwrap();
                            assert!(
                                matches!(data[0], b'x' | b'y')
                                    && data[..256].iter().all(|b| *b == data[0])
                            );
                            assert_eq!(&data[256..], b"\r\n");
                            0
                        } else if invalid && idx.is_multiple_of(5) {
                            assert_eq!(line, "-ERR value is not an integer or out of range\r\n");
                            0
                        } else if incr {
                            assert!(line.starts_with(':'), "{line}");
                            line[1..].trim_end().parse::<usize>().unwrap()
                        } else {
                            assert_eq!(line, "+OK\r\n");
                            0
                        };
                        times.push((sent.elapsed().as_nanos() as u64, read, idx, number));
                    }
                    (begin, Instant::now(), times)
                })
            })
            .collect();
        jobs.into_iter()
            .map(|j| j.join().unwrap())
            .collect::<Vec<_>>()
    });
    let from = groups.iter().map(|g| g.0).min().unwrap();
    let to = groups.iter().map(|g| g.1).max().unwrap();
    let seconds = (to - from).as_secs_f64();
    let mut read_times = vec![];
    let mut write_times = vec![];
    let mut expected_errors = 0;
    let mut seq = vec![vec![]; keys.len()];
    for (_, _, samples) in groups {
        for (ns, read, k, n) in samples {
            if read {
                read_times.push(ns)
            } else {
                write_times.push(ns)
            }
            if invalid && k.is_multiple_of(5) {
                expected_errors += 1;
            } else if incr {
                seq[k].push(n);
            }
        }
    }
    // Check every returned counter sequence and every final value off the clock.
    if incr {
        let mut c = connect(port);
        for (idx, values) in seq.iter_mut().enumerate() {
            values.sort_unstable();
            assert!(values.iter().copied().eq(1..=values.len()));
            c.get_mut().write_all(&cmds[idx][0]).unwrap();
            let mut head = String::new();
            c.read_line(&mut head).unwrap();
            assert!(head.starts_with('$') && head != "$-1\r\n", "{head}");
            let mut result = String::new();
            c.read_line(&mut result).unwrap();
            if invalid && idx.is_multiple_of(5) {
                assert_eq!(result, "bad\r\n");
            } else {
                assert_eq!(result, format!("{}\r\n", values.len()));
            }
        }
    }
    print!(
        r#"{{"elapsed_s":{seconds:.6},"ops_s":{:.1}"#,
        (count * clients) as f64 / seconds
    );
    if invalid {
        print!(r#","expected_errors":{expected_errors}"#);
    }
    stats("read", read_times);
    stats("write", write_times);
    println!("}}");
}
