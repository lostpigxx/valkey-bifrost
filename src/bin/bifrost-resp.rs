//! Loopback RESP experiment. Only for a dedicated local TiKV test cluster.
use bifrost::{
    protocol::{Error, Reply, Request, MAX_KEY, MAX_MULTI_KEYS, MAX_VALUE},
    storage::Store,
    Owner,
};
use std::{env, io, net::SocketAddrV4, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::Semaphore,
    time::timeout,
};

const IO_LIMIT: Duration = Duration::from_secs(30);
const DEADLINE: Duration = Duration::from_secs(5);
const INVALID: io::ErrorKind = io::ErrorKind::InvalidData;

// Only unsigned, canonical lengths. Never read an unbounded line.
async fn length(r: &mut (impl AsyncRead + Unpin), prefix: u8, max: usize) -> io::Result<usize> {
    if r.read_u8().await? != prefix {
        return Err(INVALID.into());
    }
    let mut n = 0;
    // Even the largest supported request needs only seven digits before CRLF.
    for i in 0..=7 {
        let b = r.read_u8().await?;
        if b == b'\r' && i > 0 && r.read_u8().await? == b'\n' {
            return Ok(n);
        }
        if !b.is_ascii_digit() || (n == 0 && i != 0) {
            return Err(INVALID.into());
        }
        n = n * 10 + usize::from(b - b'0');
        if n > max {
            return Err(INVALID.into());
        }
    }
    Err(INVALID.into())
}

async fn frame(r: &mut (impl AsyncRead + Unpin)) -> io::Result<Vec<Vec<u8>>> {
    let count = length(r, b'*', MAX_MULTI_KEYS + 1).await?;
    if count == 0 {
        return Err(INVALID.into());
    }
    let mut args = Vec::with_capacity(count);
    let mut budget = MAX_KEY + MAX_VALUE + 64;
    for _ in 0..count {
        let size = length(r, b'$', budget).await?;
        budget -= size;
        let mut arg = vec![0; size];
        r.read_exact(&mut arg).await?;
        if r.read_u16().await? != u16::from_be_bytes(*b"\r\n") {
            return Err(INVALID.into());
        }
        args.push(arg);
    }
    Ok(args)
}

fn hello(id: u64, resp3: bool) -> Vec<u8> {
    let (header, proto) = if resp3 { ("%7", 3) } else { ("*14", 2) };
    let version = env!("CARGO_PKG_VERSION");
    format!(
        "{header}\r\n$6\r\nserver\r\n$7\r\nbifrost\r\n$7\r\nversion\r\n${}\r\n{version}\r\n\
         $5\r\nproto\r\n:{proto}\r\n$2\r\nid\r\n:{id}\r\n$4\r\nmode\r\n$10\r\nstandalone\r\n\
         $4\r\nrole\r\n$6\r\nmaster\r\n$7\r\nmodules\r\n*0\r\n",
        version.len()
    )
    .into_bytes()
}

fn error(e: Error) -> Vec<u8> {
    format!("-{}\r\n", e.message()).into_bytes()
}

fn bulk(bytes: &[u8]) -> Vec<u8> {
    let mut out = format!("${}\r\n", bytes.len()).into_bytes();
    out.extend_from_slice(bytes);
    out.extend_from_slice(b"\r\n");
    out
}

async fn execute(store: &Store, req: Request, resp3: bool) -> Vec<u8> {
    // A timed-out write can still commit, just as in the module.
    let expired = if req.is_read() {
        Error::Timeout
    } else {
        Error::Unknown
    };
    match timeout(DEADLINE, store.execute(req)).await {
        Err(_) => error(expired),
        Ok(Err(e)) => error(e),
        Ok(Ok(Reply::Ok)) => b"+OK\r\n".to_vec(),
        Ok(Ok(Reply::Number(value))) => format!(":{value}\r\n").into_bytes(),
        Ok(Ok(Reply::Value(None))) if resp3 => b"_\r\n".to_vec(),
        Ok(Ok(Reply::Value(None))) => b"$-1\r\n".to_vec(),
        Ok(Ok(Reply::Value(Some(bytes)))) => bulk(&bytes),
        Ok(Ok(_)) => error(Error::Unknown),
    }
}

async fn serve(stream: TcpStream, store: &Store, id: u64) -> io::Result<()> {
    stream.set_nodelay(true)?;
    let mut conn = BufReader::new(stream);
    let mut resp3 = false;
    loop {
        let request = match timeout(IO_LIMIT, frame(&mut conn)).await? {
            Ok(request) => request,
            Err(e) if e.kind() == INVALID => {
                return timeout(
                    DEADLINE,
                    conn.write_all(b"-ERR invalid or oversized RESP frame\r\n"),
                )
                .await?;
            }
            Err(e) => return Err(e),
        };
        let args: Vec<_> = request.iter().map(Vec::as_slice).collect();
        let cmd = args[0];
        #[cfg(feature = "bench-metrics")]
        if cmd.eq_ignore_ascii_case(b"INFO")
            && args.len() == 2
            && args[1].eq_ignore_ascii_case(b"bifrost")
        {
            let stats = bulk(store.benchmark_info().as_bytes());
            timeout(DEADLINE, conn.write_all(&stats)).await??;
            continue;
        }
        let reply = if cmd.eq_ignore_ascii_case(b"PING") && args.len() == 1 {
            b"+PONG\r\n".to_vec()
        } else if cmd.eq_ignore_ascii_case(b"SELECT") && matches!(&args[1..], [b"0"]) {
            b"+OK\r\n".to_vec()
        } else if cmd.eq_ignore_ascii_case(b"HELLO") && matches!(&args[1..], [] | [b"2"] | [b"3"]) {
            if args.len() == 2 {
                resp3 = args[1] == b"3";
            }
            hello(id, resp3)
        } else if cmd.eq_ignore_ascii_case(b"CLIENT")
            && args.get(1).is_some_and(|sub| {
                sub.eq_ignore_ascii_case(b"SETINFO")
                    || sub.eq_ignore_ascii_case(b"MAINT_NOTIFICATIONS")
            })
        {
            // Optional redis-py negotiation. No metadata or subscription was accepted.
            b"-ERR unsupported CLIENT subcommand\r\n".to_vec()
        } else if let Some(request) = Request::parse_standard(&args) {
            match request {
                Ok(req) => execute(store, req, resp3).await,
                Err(e) => error(e),
            }
        } else {
            // Never run a pipeline suffix in the wrong DB or outside a rejected MULTI.
            return timeout(
                DEADLINE,
                conn.write_all(b"-ERR unsupported command or session option\r\n"),
            )
            .await?;
        };
        timeout(DEADLINE, conn.write_all(&reply)).await??;
    }
}

// One expected authority per process. Configuring it never transfers a slot.
fn parse_owner(args: &[String]) -> Option<Owner> {
    fn number(s: &str) -> Option<u64> {
        if !s.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        s.parse().ok().filter(|&n| n > 0)
    }
    match args {
        [] => Some(Owner::default()),
        [id, epoch] => Some(Owner {
            id: number(id)?,
            epoch: number(epoch)?,
        }),
        _ => None,
    }
}

#[tokio::main(worker_threads = 4)]
async fn main() -> io::Result<()> {
    let usage = || {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "usage: bifrost-resp 127.0.0.1:PD_PORT LISTEN_PORT [OWNER EPOCH]",
        )
    };
    let args: Vec<_> = env::args().skip(1).collect();
    let [pd, port, authority @ ..] = args.as_slice() else {
        return Err(usage());
    };
    let owner = parse_owner(authority).ok_or_else(usage)?;
    let endpoint: SocketAddrV4 = pd.parse().map_err(|_| usage())?;
    if !endpoint.ip().is_loopback() || endpoint.port() == 0 {
        return Err(usage());
    }
    let port: u16 = port.parse().map_err(|_| usage())?;
    let listener = TcpListener::bind(("127.0.0.1", port)).await?;
    let store = Arc::new(Store::tikv(vec![pd.clone()], owner));
    let slots = Arc::new(Semaphore::new(64));
    println!(
        "Bifrost RESP prototype listening on {} owner={} epoch={}",
        listener.local_addr()?,
        owner.id,
        owner.epoch
    );
    for id in 1.. {
        let permit = slots.clone().acquire_owned().await.unwrap();
        let (socket, _) = listener.accept().await?;
        let store = store.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let _ = serve(socket, &store, id).await;
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn authority_is_optional_but_must_be_a_complete_positive_pair() {
        let parse =
            |s: &str| parse_owner(&s.split_whitespace().map(str::to_owned).collect::<Vec<_>>());
        assert_eq!(parse(""), Some(Owner::default()));
        assert_eq!(parse("2 3"), Some(Owner { id: 2, epoch: 3 }));
        for bad in [
            "1",
            "1 1 2",
            "0 1",
            "1 0",
            "+1 2",
            "2 -1",
            "x 2",
            "1 18446744073709551616",
        ] {
            assert_eq!(parse(bad), None, "{bad}");
        }
    }

    #[tokio::test]
    async fn frames_preserve_binary_payload_and_pipeline_boundary() {
        let mut input =
            &b"*3\r\n$3\r\nSET\r\n$0\r\n\r\n$4\r\n\0\r\n\xff\r\n*1\r\n$4\r\nPING\r\n"[..];
        assert_eq!(
            frame(&mut input).await.unwrap(),
            [b"SET".as_slice(), b"", b"\0\r\n\xff"]
        );
        assert_eq!(frame(&mut input).await.unwrap(), [b"PING".as_slice()]);
        assert!(input.is_empty());
    }

    #[tokio::test]
    async fn incomplete_or_invalid_frames_never_become_commands() {
        for mut bad in [
            b"*0\r\n".as_slice(),
            b"*01\r\n$3\r\nGET\r\n",
            b"*1\r\n$10485760\r\n",
            b"*1\r\n$-1\r\n",
            b"*1\r\n$3\r\nGET\rX",
        ] {
            assert_eq!(frame(&mut bad).await.unwrap_err().kind(), INVALID);
        }
        let mut partial = b"*1\r\n$4\r\nGET".as_slice();
        assert_eq!(
            frame(&mut partial).await.unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );
    }
}
