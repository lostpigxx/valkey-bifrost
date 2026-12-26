//! Main-thread-only Valkey handles. Tokio receives owned requests and numeric IDs.
use crate::{
    protocol::{Error, Reply, Request, Result},
    storage::{Store, MAX_BATCH},
    Owner,
};
use std::{
    cell::RefCell,
    collections::HashMap,
    ffi::{c_char, c_int, c_void, CString},
    io::{self, Read, Write},
    os::{fd::AsRawFd, unix::net::UnixStream},
    slice,
    sync::{mpsc, Arc},
    time::Duration,
};
use tokio::runtime::{Builder, Runtime};

type Ptr = *mut c_void;
type Answer = Result<Reply>;

unsafe extern "C" {
    fn bf_init(ctx: Ptr) -> c_int;
    fn bf_register(ctx: Ptr, fd: c_int) -> c_int;
    fn bf_unregister(fd: c_int) -> c_int;
    fn bf_arg(s: Ptr, len: *mut usize) -> *const u8;
    fn bf_block(ctx: Ptr, timeout_ms: i64) -> Ptr;
    fn bf_complete(bc: Ptr, result: Ptr);
    fn bf_error(ctx: Ptr, message: *const c_char) -> c_int;
    fn bf_ok(ctx: Ptr) -> c_int;
    fn bf_type(ctx: Ptr, name: *const c_char) -> c_int;
    fn bf_array(ctx: Ptr, len: i64) -> c_int;
    fn bf_set(ctx: Ptr, len: i64) -> c_int;
    fn bf_map(ctx: Ptr, len: i64) -> c_int;
    fn bf_null(ctx: Ptr) -> c_int;
    fn bf_null_array(ctx: Ptr) -> c_int;
    fn bf_resp3(ctx: Ptr) -> c_int;
    fn bf_scan_score(ctx: Ptr, n: f64) -> c_int;
    fn bf_score(ctx: Ptr, n: f64) -> c_int;
    fn bf_number(ctx: Ptr, n: i64) -> c_int;
    fn bf_bytes(ctx: Ptr, bytes: *const u8, len: usize) -> c_int;
    fn bf_metric(ctx: Ptr, name: *const c_char, value: u64);
}

struct Config {
    pd: Vec<String>,
    owner: Owner,
    memory: bool,
    workers: usize,
    cache_entries: usize,
    write_batch: usize,
    point_cleanup: bool,
    write_adaptive: bool,
    write_wait: Duration,
    limit: usize,
    deadline: Duration,
}

fn bounded<T: std::str::FromStr + Ord>(v: &str, min: T, max: T) -> Option<T> {
    v.parse().ok().filter(|n| *n >= min && *n <= max)
}

impl Config {
    fn parse(args: &[&[u8]]) -> Option<Self> {
        let mut cfg = Self {
            pd: vec!["127.0.0.1:2379".into()],
            owner: Owner::default(),
            memory: false,
            workers: 4,
            cache_entries: 0,
            write_batch: MAX_BATCH,
            point_cleanup: true,
            write_adaptive: true,
            write_wait: Duration::from_millis(1),
            limit: 256,
            deadline: Duration::from_secs(5),
        };
        let mut seen = std::collections::HashSet::new();
        for arg in args {
            let (k, v) = std::str::from_utf8(arg).ok()?.split_once('=')?;
            if !seen.insert(k) {
                return None;
            }
            match k {
                "backend" => {
                    cfg.memory = match v {
                        "memory" => true,
                        "tikv" => false,
                        _ => return None,
                    }
                }
                "pd_endpoints" if v.split(',').all(|s| !s.is_empty()) => {
                    cfg.pd = v.split(',').map(str::to_owned).collect()
                }
                "owner" => cfg.owner.id = bounded(v, 1, u64::MAX)?,
                "epoch" => cfg.owner.epoch = bounded(v, 1, u64::MAX)?,
                "point_cleanup" => cfg.point_cleanup = bounded(v, 0, 1)? == 1,
                "write_wait_us" => {
                    cfg.write_wait = Duration::from_micros(bounded(v, 0, 120_000_000)?)
                }
                "write_adaptive" => cfg.write_adaptive = bounded(v, 0, 1)? == 1,
                "write_batch" => cfg.write_batch = bounded(v, 1, MAX_BATCH)?,
                "cache_entries" => cfg.cache_entries = bounded(v, 0, 4096)?,
                "worker_threads" => cfg.workers = bounded(v, 1, 128)?,
                "max_inflight" => cfg.limit = bounded(v, 1, 4096)?,
                "timeout_ms" => cfg.deadline = Duration::from_millis(bounded(v, 1, 120_000)?),
                _ => return None,
            }
        }
        if cfg.memory && (cfg.owner != Owner::default() || seen.contains("pd_endpoints")) {
            return None;
        }
        Some(cfg)
    }
}

struct Completion {
    id: u64,
    answer: Answer,
    timeout: bool,
}

#[derive(Clone)]
struct Sender {
    queue: mpsc::Sender<Completion>,
    notify: Arc<UnixStream>,
}

impl Sender {
    fn send(&self, job: Completion) {
        if self.queue.send(job).is_err() {
            return;
        }
        // Enqueue before signalling. A full socket already has a wakeup pending.
        loop {
            match (&*self.notify).write(&[1]) {
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                _ => break,
            }
        }
    }
}

struct Service {
    store: Arc<Store>,
    runtime: Runtime,
    send: Sender,
    recv: mpsc::Receiver<Completion>,
    wakeup: UnixStream,
    pending: HashMap<u64, Ptr>,
    limit: usize,
    deadline: Duration,
    next: u64,
    rejected: u64,
    timeouts: u64,
    unknown: u64,
    errors: u64,
}

thread_local! {
    static MODULE: RefCell<Option<Service>> = const { RefCell::new(None) };
}

impl Service {
    fn new(cfg: Config) -> io::Result<Self> {
        let (wakeup, notify) = UnixStream::pair()?;
        wakeup.set_nonblocking(true)?;
        notify.set_nonblocking(true)?;
        let (queue, recv) = mpsc::channel();
        let store = if cfg.memory {
            Store::memory()
        } else {
            Store::tikv(cfg.pd, cfg.owner)
        };
        let runtime = Builder::new_multi_thread()
            .worker_threads(cfg.workers)
            .thread_name("bifrost-io")
            .enable_all()
            .build()?;
        Ok(Self {
            store: Arc::new(
                store
                    .with_cache(cfg.cache_entries)
                    .with_point_cleanup(cfg.point_cleanup)
                    .with_write_batch(cfg.write_batch)
                    .with_adaptive_writes(cfg.write_adaptive)
                    .with_write_wait(cfg.write_wait),
            ),
            runtime,
            send: Sender {
                queue,
                notify: Arc::new(notify),
            },
            recv,
            wakeup,
            pending: HashMap::new(),
            limit: cfg.limit,
            deadline: cfg.deadline,
            next: 0,
            rejected: 0,
            timeouts: 0,
            unknown: 0,
            errors: 0,
        })
    }

    fn submit(&mut self, ctx: Ptr, slot: u16, args: &[&[u8]]) -> c_int {
        if self.pending.len() >= self.limit {
            self.rejected += 1;
            return error(ctx, "BUSY Bifrost request limit reached");
        }
        let req = match Request::parse(slot, args) {
            Ok(req) => req,
            Err(e) => return error(ctx, e.message()),
        };
        let deadline = tokio::time::Instant::now() + self.deadline;
        // The server-side watchdog also handles CLIENT UNBLOCK TIMEOUT.
        let bc = unsafe { bf_block(ctx, self.deadline.as_millis() as i64 + 100) };
        if bc.is_null() {
            return error(ctx, "ERR cannot block client");
        }
        self.next = self.next.wrapping_add(1);
        let id = self.next;
        self.pending.insert(id, bc);
        let store = self.store.clone();
        let send = self.send.clone();
        let timeout_err = if req.is_read() {
            Error::Timeout
        } else {
            Error::Unknown
        };
        let task = self
            .runtime
            .spawn(async move { tokio::time::timeout_at(deadline, store.execute(req)).await });
        // Observe task panics too. Each successfully blocked client produces
        // exactly one completion, even when the client has already gone away.
        self.runtime.spawn(async move {
            let (answer, timeout) = match task.await {
                Ok(Ok(answer)) => (answer, false),
                Ok(Err(_)) => (Err(timeout_err), true),
                Err(_) => (Err(Error::Unknown), false),
            };
            send.send(Completion {
                id,
                answer,
                timeout,
            });
        });
        0
    }

    fn drain(&mut self) {
        let mut buf = [0; 4096];
        let _ = self.wakeup.read(&mut buf);
        while let Ok(job) = self.recv.try_recv() {
            if let Some(bc) = self.pending.remove(&job.id) {
                self.timeouts += u64::from(job.timeout);
                self.errors += u64::from(job.answer.is_err());
                self.unknown += u64::from(matches!(job.answer, Err(Error::Unknown)));
                // Valkey owns this Box until its free_privdata callback.
                unsafe { bf_complete(bc, Box::into_raw(Box::new(job.answer)).cast()) }
            }
        }
    }
}

// All argv pointers belong to Valkey until the calling callback returns.
unsafe fn arguments<'a>(argv: *const Ptr, argc: c_int) -> Vec<&'a [u8]> {
    if argc <= 0 {
        return vec![];
    }
    unsafe { slice::from_raw_parts(argv, argc as usize) }
        .iter()
        .map(|s| {
            let mut len = 0;
            let ptr = unsafe { bf_arg(*s, &mut len) };
            if len == 0 {
                &[][..]
            } else {
                unsafe { slice::from_raw_parts(ptr, len) }
            }
        })
        .collect()
}

fn error(ctx: Ptr, msg: &'static str) -> c_int {
    let s = CString::new(msg).expect("static message without NUL");
    unsafe { bf_error(ctx, s.as_ptr()) }
}

#[no_mangle]
unsafe extern "C" fn ValkeyModule_OnLoad(ctx: Ptr, argv: *const Ptr, argc: c_int) -> c_int {
    if unsafe { bf_init(ctx) } != 0 {
        return 1;
    }
    let Some(config) = Config::parse(&unsafe { arguments(argv, argc) }) else {
        eprintln!("bifrost: invalid module options");
        return 1;
    };
    let Ok(service) = Service::new(config) else {
        return 1;
    };
    if unsafe { bf_register(ctx, service.wakeup.as_raw_fd()) } != 0 {
        return 1;
    }
    MODULE.with(|m| *m.borrow_mut() = Some(service));
    0
}

#[no_mangle]
extern "C" fn ValkeyModule_OnUnload(_: Ptr) -> c_int {
    MODULE.with(|m| {
        let mut slot = m.borrow_mut();
        if let Some(s) = slot.as_ref() {
            if !s.pending.is_empty() || unsafe { bf_unregister(s.wakeup.as_raw_fd()) } != 0 {
                return 1;
            }
        }
        drop(slot.take());
        0
    })
}

#[no_mangle]
unsafe extern "C" fn bf_apply_positions(argv: *const Ptr, argc: c_int) -> u64 {
    if !(5..=64).contains(&argc) {
        return 0;
    }
    let args = unsafe { arguments(argv, argc) };
    crate::protocol::Compare::layout(&args).map_or(0, |groups| {
        groups
            .iter()
            .fold(0, |mask, (index, _)| mask | (1u64 << index))
    })
}

#[no_mangle]
unsafe extern "C" fn bf_submit(ctx: Ptr, slot: u32, argv: *const Ptr, argc: c_int) -> c_int {
    MODULE.with(|m| match m.borrow_mut().as_mut() {
        Some(s) => s.submit(ctx, slot as u16, &unsafe { arguments(argv, argc) }),
        None => error(ctx, "ERR module unavailable"),
    })
}

#[no_mangle]
extern "C" fn bf_ready() {
    MODULE.with(|m| {
        if let Some(s) = m.borrow_mut().as_mut() {
            s.drain()
        }
    });
}

#[no_mangle]
unsafe extern "C" fn bf_reply(ctx: Ptr, result: Ptr) -> c_int {
    // Valkey invokes this before bf_free, and only for connected clients.
    unsafe {
        match &*result.cast::<Answer>() {
            Ok(reply) => send_reply(ctx, reply),
            Err(e) => error(ctx, e.message()),
        }
    }
}

unsafe fn send_reply(ctx: Ptr, reply: &Reply) -> c_int {
    unsafe {
        match reply {
            Reply::Array(items) => {
                let rc = bf_array(ctx, items.len() as i64);
                for item in items {
                    send_reply(ctx, item);
                }
                rc
            }
            Reply::Status(result) => {
                let rc = bf_array(ctx, 2);
                if let Some(item) = result {
                    bf_bytes(ctx, b"COMMITTED".as_ptr(), 9);
                    send_reply(ctx, item);
                } else {
                    bf_bytes(ctx, b"MISSING".as_ptr(), 7);
                    bf_null(ctx);
                }
                rc
            }
            Reply::Ok => bf_ok(ctx),
            Reply::Type(name) => bf_type(ctx, CString::new(*name).unwrap().as_ptr()),
            Reply::Value(None) => bf_null(ctx),
            Reply::Value(Some(v)) => bf_bytes(ctx, v.as_ptr(), v.len()),
            Reply::Values(items) => {
                let rc = bf_array(ctx, items.len() as i64);
                for item in items {
                    match item {
                        Some(v) => bf_bytes(ctx, v.as_ptr().cast(), v.len()),
                        None => bf_null(ctx),
                    };
                }
                rc
            }
            Reply::Scored(items, with_scores) => {
                let nested = *with_scores && bf_resp3(ctx) != 0;
                let width = if *with_scores && !nested { 2 } else { 1 };
                let rc = bf_array(ctx, items.len() as i64 * width);
                for (m, s) in items {
                    if nested {
                        bf_array(ctx, 2);
                    }
                    bf_bytes(ctx, m.as_ptr(), m.len());
                    if *with_scores {
                        bf_score(ctx, s.value());
                    }
                }
                rc
            }
            Reply::NullArray => bf_null_array(ctx),
            Reply::Rank(n, s) => {
                let rc = bf_array(ctx, 2);
                bf_number(ctx, *n);
                bf_score(ctx, s.value());
                rc
            }
            Reply::Score(None) => bf_null(ctx),
            Reply::Score(Some(n)) => bf_score(ctx, n.value()),
            Reply::Scores(items) => {
                let rc = bf_array(ctx, items.len() as i64);
                for item in items {
                    match item {
                        Some(n) => bf_score(ctx, n.value()),
                        None => bf_null(ctx),
                    };
                }
                rc
            }
            Reply::Number(n) => bf_number(ctx, *n),
            Reply::Set(items) => {
                let rc = bf_set(ctx, items.len() as i64);
                for item in items {
                    bf_bytes(ctx, item.as_ptr(), item.len());
                }
                rc
            }
            Reply::Numbers(items) => {
                let rc = bf_array(ctx, items.len() as i64);
                for n in items {
                    bf_number(ctx, *n);
                }
                rc
            }
            Reply::ZScan(cursor, page) => {
                let rc = bf_array(ctx, 2);
                bf_bytes(ctx, cursor.as_ptr(), cursor.len());
                bf_array(ctx, (page.len() * 2) as i64);
                for (m, s) in page {
                    bf_bytes(ctx, m.as_ptr(), m.len());
                    bf_scan_score(ctx, s.value());
                }
                rc
            }
            Reply::Scan(cursor, page) => {
                let rc = bf_array(ctx, 2);
                bf_bytes(ctx, cursor.as_ptr(), cursor.len());
                bf_array(ctx, page.len() as i64);
                for item in page {
                    bf_bytes(ctx, item.as_ptr(), item.len());
                }
                rc
            }
            Reply::Map(items) => {
                let rc = bf_map(ctx, items.len() as i64);
                for (field, value) in items {
                    bf_bytes(ctx, field.as_ptr(), field.len());
                    bf_bytes(ctx, value.as_ptr(), value.len());
                }
                rc
            }
        }
    }
}

#[no_mangle]
unsafe extern "C" fn bf_free(result: Ptr) {
    unsafe { drop(Box::from_raw(result.cast::<Answer>())) }
}

#[no_mangle]
extern "C" fn bf_metrics(ctx: Ptr) {
    MODULE.with(|m| {
        if let Some(s) = m.borrow().as_ref() {
            unsafe {
                let (hits, loads, joined) = s.store.cache_stats();
                bf_metric(ctx, c"read_snapshots".as_ptr(), s.store.read_snapshots());
                bf_metric(ctx, c"grouped".as_ptr(), s.store.grouped());
                let (batches, keys, splits, isolated) = s.store.cross_stats();
                bf_metric(ctx, c"cross_batches".as_ptr(), batches);
                bf_metric(ctx, c"cross_keys".as_ptr(), keys);
                bf_metric(ctx, c"cross_splits".as_ptr(), splits);
                bf_metric(ctx, c"cross_isolated".as_ptr(), isolated);
                bf_metric(ctx, c"cache_hits".as_ptr(), hits);
                bf_metric(ctx, c"cache_loads".as_ptr(), loads);
                bf_metric(ctx, c"cache_joined".as_ptr(), joined);
                bf_metric(ctx, c"inflight".as_ptr(), s.pending.len() as u64);
                bf_metric(ctx, c"accepted".as_ptr(), s.next);
                bf_metric(ctx, c"rejected".as_ptr(), s.rejected);
                bf_metric(ctx, c"timeouts".as_ptr(), s.timeouts);
                bf_metric(ctx, c"errors".as_ptr(), s.errors);
                bf_metric(ctx, c"unknown".as_ptr(), s.unknown);
                s.store
                    .write_metrics(|name, value| bf_metric(ctx, name.as_ptr(), value));
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn config_limits() {
        assert!(!Config::parse(&[]).unwrap().memory);
        assert!(Config::parse(&[b"backend=memory", b"timeout_ms=0"]).is_none());
        assert!(Config::parse(&[b"backend=memory", b"owner=2"]).is_none());
        assert!(Config::parse(&[b"owner=2", b"owner=1"]).is_none());
        assert!(Config::parse(&[]).unwrap().point_cleanup);
        assert!(!Config::parse(&[b"point_cleanup=0"]).unwrap().point_cleanup);
        assert!(Config::parse(&[b"point_cleanup=2"]).is_none());
        assert_eq!(
            Config::parse(&[]).unwrap().write_wait,
            Duration::from_millis(1)
        );
        assert!(Config::parse(&[b"write_wait_us=0"])
            .unwrap()
            .write_wait
            .is_zero());
        assert!(Config::parse(&[b"write_wait_us=120000001"]).is_none());
        assert!(Config::parse(&[]).unwrap().write_adaptive);
        assert!(
            !Config::parse(&[b"write_adaptive=0"])
                .unwrap()
                .write_adaptive
        );
        assert!(Config::parse(&[b"write_adaptive=2"]).is_none());
        assert_eq!(Config::parse(&[]).unwrap().write_batch, 16);
        assert_eq!(Config::parse(&[b"write_batch=1"]).unwrap().write_batch, 1);
        assert!(Config::parse(&[b"write_batch=0"]).is_none());
        assert!(Config::parse(&[b"write_batch=17"]).is_none());
        assert!(Config::parse(&[b"pd_endpoint=typo"]).is_none());
    }
}
