use bifrost::{
    protocol::{Error, Reply, Request, Result},
    storage::Store,
};
use std::sync::Arc;

async fn run(db: &Store, args: &[&[u8]]) -> Result<Reply> {
    db.execute(Request::parse(903, args)?).await
}

#[tokio::test]
async fn binary_strings_and_atomic_errors() {
    let db = Store::memory();
    let k = b"{demo}\x00\xff";
    assert_eq!(run(&db, &[b"br.get", k]).await, Ok(Reply::Value(None)));
    for val in [
        b"".as_slice(),
        b"a\0\xff",
        b"9223372036854775807",
        b"-9223372036854775808",
    ] {
        assert_eq!(run(&db, &[b"BR.SET", k, val]).await, Ok(Reply::Ok));
        let delta = if val.starts_with(b"-") {
            b"-1".as_slice()
        } else {
            b"1"
        };
        let err = if val.len() > 10 {
            Error::Overflow
        } else {
            Error::Integer
        };
        assert_eq!(run(&db, &[b"BR.INCRBY", k, delta]).await, Err(err));
        assert_eq!(
            run(&db, &[b"BR.GET", k]).await,
            Ok(Reply::Value(Some(val.to_vec())))
        );
    }
    for n in [1, 0] {
        assert_eq!(run(&db, &[b"BR.DEL", k]).await, Ok(Reply::Number(n)));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hundred_thousand_increments() {
    let db = Arc::new(Store::memory());
    let mut jobs = vec![];
    for _ in 0..100 {
        let db = db.clone();
        jobs.push(tokio::spawn(async move {
            let mut results = Vec::new();
            for _ in 0..1000 {
                let Reply::Number(n) = run(&db, &[b"BR.INCRBY", b"{demo}k", b"1"]).await.unwrap()
                else {
                    panic!("missing increment result")
                };
                results.push(n);
            }
            results
        }));
    }
    let mut all = vec![];
    for job in jobs {
        all.extend(job.await.unwrap());
    }
    all.sort_unstable();
    assert!(all.into_iter().eq(1..=100_000));
    assert_eq!(
        run(&db, &[b"BR.GET", b"{demo}k"]).await,
        Ok(Reply::Value(Some(b"100000".to_vec())))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PD/TiKV pair via tests/stack.py"]
async fn tikv_independent_clients() {
    let pd = std::env::var("BIFROST_TEST_PD").unwrap();
    let connect = || Store::tikv(vec![pd.clone()], Default::default());
    let db = connect();
    let key = b"{demo}counter";
    assert_eq!(run(&db, &[b"BR.SET", key, b"0"]).await, Ok(Reply::Ok));
    let mut jobs = vec![];
    for _ in 0..2 {
        let db = connect();
        jobs.push(tokio::spawn(async move {
            let mut values = vec![];
            for _ in 0..50 {
                let Reply::Number(n) = run(&db, &[b"BR.INCRBY", key, b"1"]).await.unwrap() else {
                    panic!()
                };
                values.push(n);
            }
            values
        }));
    }
    let mut all = vec![];
    for job in jobs {
        all.extend(job.await.unwrap());
    }
    all.sort_unstable();
    assert!(all.into_iter().eq(1..=100));
    assert_eq!(
        run(&connect(), &[b"BR.GET", key]).await,
        Ok(Reply::Value(Some(b"100".to_vec())))
    );
    assert_eq!(run(&db, &[b"BR.DEL", key]).await, Ok(Reply::Number(1)));
    assert_eq!(run(&db, &[b"BR.GET", key]).await, Ok(Reply::Value(None)));
}
