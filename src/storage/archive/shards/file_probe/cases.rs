//! Fixtures and the old full loader live outside the measured reader.
use super::*;
use crate::protocol::RequestId;
use std::path::PathBuf;

type Rows = BTreeMap<Vec<u8>, Vec<u8>>;
const HASH: &[u8] = b"{t}hash";
const SET: &[u8] = b"{t}set";
const LIST: &[u8] = b"{t}list";
const LONG: &[u8] = b"{t}aa";
const SHORT: &[u8] = b"{t}z";
const STRING: &[u8] = b"{t}string";
const GONE: &[u8] = b"{t}gone";

struct Sample(PathBuf);

impl Sample {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!(
            "p44-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir(&dir).unwrap();
        let path = dir.join("sample");
        fs::create_dir(directory(&path)).unwrap();
        Self(path)
    }

    fn write(&self, rows: &[Row<'_>], width: usize) {
        let source = (7, 19);
        let mut manifest = MAGIC.to_vec();
        manifest.extend(source_id(source));
        manifest.extend((rows.len() as u32).to_be_bytes());
        manifest.extend((rows.len().div_ceil(width) as u32).to_be_bytes());
        for (i, chunk) in rows.chunks(width).enumerate() {
            let body = part(source, i, chunk);
            fs::write(part_path(&directory(&self.0), i), &body).unwrap();
            manifest.extend(hash(&body));
        }
        self.seal(manifest);
    }

    fn seal(&self, mut manifest: Vec<u8>) {
        manifest.extend(hash(&manifest));
        fs::write(&self.0, manifest).unwrap();
    }

    fn edit_part(&self, i: usize, reseal: bool, change: impl FnOnce(&mut Vec<u8>)) {
        let path = part_path(&directory(&self.0), i);
        let mut body = fs::read(&path).unwrap();
        change(&mut body);
        fs::write(path, &body).unwrap();
        if reseal {
            let mut manifest = fs::read(&self.0).unwrap();
            manifest.truncate(manifest.len() - 32);
            manifest[32 + i * 32..64 + i * 32].copy_from_slice(&hash(&body));
            self.seal(manifest);
        }
    }

    fn compare(&self, label: &str, valid: bool) -> Option<(Stats, Stats)> {
        assert_eq!(load(&self.0).is_ok(), valid, "load: {label}");
        let [plain, cached] = [false, true].map(|reuse| {
            let result = verify(&self.0, reuse, || {});
            assert_eq!(
                result.is_ok(),
                valid,
                "probe: {label} reuse={reuse} {result:?}"
            );
            result.ok()
        });
        println!("matched valid={valid} {label}");
        plain.zip(cached)
    }
}

impl Drop for Sample {
    fn drop(&mut self) {
        fs::remove_dir_all(self.0.parent().unwrap()).unwrap();
    }
}

fn authorize(rows: &mut Rows, name: &[u8]) {
    let slot = key_slot(name);
    let state = State {
        owner: Owner::default(),
        revision: 9,
    };
    rows.insert(slot_key(slot), state.owner.encode());
    rows.insert(stripe_key(slot, stripe(name)), state.encode());
}

fn marker(name: &[u8]) -> Vec<u8> {
    data_key(key_slot(name), name)
}

fn header(name: &[u8]) -> Vec<u8> {
    object::header_key(key_slot(name), name)
}

fn field(name: &[u8], member: &[u8]) -> Vec<u8> {
    let mut key = object::prefix(key_slot(name), name, 3);
    key.extend_from_slice(member);
    key
}

fn reverse(name: &[u8], score: f64, member: &[u8]) -> Vec<u8> {
    object::order_key(key_slot(name), name, 3, Score::new(score).unwrap(), member)
}

fn list(i: usize) -> Vec<u8> {
    object::position_key(key_slot(LIST), LIST, 3, i)
}

fn receipt_key() -> Vec<u8> {
    receipt::key(
        key_slot(GONE),
        GONE,
        &RequestId {
            deadline: 123,
            nonce: vec![0, 255],
        },
    )
}

fn fixture() -> Rows {
    let mut rows = Rows::new();
    for name in [b"".as_slice(), STRING, GONE, HASH, SET, LIST, LONG, SHORT] {
        authorize(&mut rows, name);
    }
    rows.insert(marker(b""), vec![0; 8]);
    rows.insert(
        marker(STRING),
        Record {
            expires: 1,
            value: vec![0, 255],
        }
        .encode(),
    );
    rows.insert(
        receipt_key(),
        receipt::encode(2, &Ok(Reply::Number(3))).unwrap(),
    );
    for (name, kind, count, bytes) in [
        (HASH, Kind::Hash, 2, 3),
        (SET, Kind::Set, 1, 0),
        (LIST, Kind::List, 3, 1),
        (LONG, Kind::ZSet, 3, 27),
        (SHORT, Kind::ZSet, 1, 9),
    ] {
        let h = Header {
            kind,
            generation: 3,
            count,
            bytes,
            expires: 1,
        };
        rows.insert(marker(name), kind.marker().to_vec());
        rows.insert(header(name), h.encode());
    }
    rows.insert(field(HASH, b""), vec![0, 255]);
    rows.insert(field(HASH, b"x"), vec![]);
    rows.insert(field(SET, b""), vec![]);
    rows.insert(list(0), vec![]);
    rows.insert(list(1), vec![0]);
    rows.insert(list(2), vec![]);
    for (name, score, member) in [
        (LONG, 2., b"".as_slice()),
        (LONG, -1., b"a"),
        (LONG, -1., b"a\0"),
        (SHORT, 0., b"x"),
    ] {
        rows.insert(
            field(name, member),
            Score::new(score).unwrap().bytes().to_vec(),
        );
        rows.insert(reverse(name, score, member), vec![]);
    }
    rows
}

#[test]
fn valid_partitions() {
    let f = Sample::new();
    let rows = fixture();
    let pairs: Vec<_> = rows.iter().collect();
    assert_eq!(key_slot(LONG), key_slot(SHORT));
    assert!(header(LONG) < header(SHORT));
    assert!(field(LONG, b"") > field(SHORT, b""));
    for width in [1, 3, pairs.len()] {
        f.write(&pairs, width);
        let (stats, cached) = f.compare("mixed", true).unwrap();
        let baseline = pairs
            .iter()
            .map(|(k, v)| 8 + k.len() + v.len())
            .sum::<usize>()
            + 32 * pairs.len().div_ceil(width);
        println!(
            "mixed rows={} width={width} baseline={baseline} plain={stats:?} cached={cached:?}",
            pairs.len()
        );
        assert_eq!(stats.lookup_reads, 5);
        assert!(cached.lookup_reads <= stats.lookup_reads);
        assert_eq!(
            stats.bytes - stats.lookup_bytes,
            cached.bytes - cached.lookup_bytes
        );
        if width == pairs.len() {
            assert_eq!(cached.lookup_reads, 1);
        }
        assert_eq!(stats.score_bytes, 27);
        assert!(stats.peak <= 4 * PART_BYTES);
        let largest = (0..pairs.len().div_ceil(width))
            .map(|i| fs::metadata(part_path(&directory(&f.0), i)).unwrap().len() as usize)
            .max()
            .unwrap();
        assert!(stats.peak <= 4 * largest);
        assert!(cached.peak <= 4 * largest);
    }
    // Keep an extra root after the busy slot, so the 01 cursor still
    // owns its page when data, receipt and header cursors are all live.
    let mut tail = rows.clone();
    assert!(key_slot(HASH) < 16383);
    tail.insert(slot_key(16383), Owner::default().encode());
    f.write(&tail.iter().collect::<Vec<_>>(), tail.len());
    let (stats, cached) = f.compare("four live pages", true).unwrap();
    assert_eq!(stats.peak, cached.peak);
    assert_eq!(
        stats.peak,
        4 * fs::metadata(part_path(&directory(&f.0), 0)).unwrap().len() as usize
    );
    println!("tail root peak={}", stats.peak);
    f.write(&[], 1);
    f.compare("empty", true);
    let mut plain = Rows::from([(slot_key(8), Owner::default().encode())]);
    f.write(&plain.iter().collect::<Vec<_>>(), 1);
    f.compare("root alone", true);
    let key = vec![0xff; MAX_KEY];
    authorize(&mut plain, &key);
    plain.insert(marker(&key), vec![0; 8]);
    f.write(&plain.iter().collect::<Vec<_>>(), 1);
    let (stats, _) = f.compare("long binary key", true).unwrap();
    assert_eq!(stats.lookup_reads, 0);
}

// All damaged logical rows are written with fresh part and manifest digests.
#[test]
fn reject_semantic_damage() {
    let f = Sample::new();
    let original = fixture();
    let s = key_slot(SET);
    let mut cases = 0;
    let mut reject = |label: &str, change: &dyn Fn(&mut Rows)| {
        let mut rows = original.clone();
        change(&mut rows);
        assert_ne!(rows, original, "{label}");
        f.write(&rows.iter().collect::<Vec<_>>(), 3);
        f.compare(label, false);
        cases += 1;
    };
    reject("missing root", &|r| {
        r.remove(&slot_key(s));
    });
    reject("missing stripe", &|r| {
        r.remove(&stripe_key(s, stripe(SET)));
    });
    reject("owner mismatch", &|r| {
        r.get_mut(&slot_key(s)).unwrap()[7] = 2;
    });
    reject("slot revision overflow", &|r| {
        r.get_mut(&stripe_key(s, stripe(SET))).unwrap()[16..].fill(255);
    });
    reject("wrong slot", &|r| {
        r.insert(data_key(0, STRING), vec![0; 8]);
    });
    reject("bad String", &|r| {
        r.insert(marker(STRING), vec![0; 7]);
    });
    reject("bad historical receipt", &|r| {
        r.get_mut(&receipt_key()).unwrap().pop();
    });
    reject("missing marker", &|r| {
        r.remove(&marker(HASH));
    });
    reject("missing header", &|r| {
        r.remove(&header(LIST));
    });
    reject("String with header", &|r| {
        r.insert(marker(SET), vec![0; 8]);
    });
    reject("wrong marker type", &|r| {
        r.insert(marker(SET), object::LIST.to_vec());
    });
    reject("header ahead of stripe", &|r| {
        r.get_mut(&stripe_key(s, stripe(HASH))).unwrap()[23] = 2;
    });
    reject("missing whole group", &|r| {
        r.remove(&field(SET, b""));
    });
    reject("unowned group replaces missing one", &|r| {
        r.remove(&field(SET, b""));
        r.insert(field(STRING, b""), vec![]);
    });
    reject("retired generation", &|r| {
        r.insert(object::prefix(s, SET, 2), vec![]);
    });
    reject("future generation", &|r| {
        r.insert(object::prefix(s, SET, 4), vec![]);
    });
    reject("bad total bytes", &|r| {
        r.get_mut(&header(HASH)).unwrap()[23] += 1;
    });
    reject("member count too small", &|r| {
        r.get_mut(&header(HASH)).unwrap()[19] -= 1;
    });
    reject("set value with balanced bytes", &|r| {
        r.insert(field(SET, b""), vec![0]);
        *r.get_mut(&header(SET)).unwrap().last_mut().unwrap() = 1;
    });
    reject("list hole", &|r| {
        r.remove(&list(1));
        r.insert(list(3), vec![0]);
    });
    reject("list encoded as field", &|r| {
        r.remove(&list(0));
        r.insert(field(LIST, b""), vec![]);
    });
    reject("missing reverse", &|r| {
        r.remove(&reverse(SHORT, 0., b"x"));
    });
    reject("extra reverse", &|r| {
        r.insert(reverse(SHORT, 0., b"y"), vec![]);
    });
    reject("same score, wrong member", &|r| {
        r.remove(&reverse(LONG, -1., b"a\0"));
        r.insert(reverse(LONG, -1., b"a\xff"), vec![]);
    });
    reject("reverse value", &|r| {
        r.insert(reverse(SHORT, 0., b"x"), vec![0]);
    });
    reject("forward wrong score", &|r| {
        r.insert(field(SHORT, b"x"), Score::new(1.).unwrap().bytes().to_vec());
    });
    reject("malformed order key", &|r| {
        r.insert(vec![6, 0, 0, 255, 255], vec![]);
    });
    reject("local watermark", &|r| {
        r.insert(vec![8, 0, 0], vec![0; 8]);
    });
    println!("semantic corruptions rejected={cases}");
}

#[test]
fn reject_bad_files() {
    let f = Sample::new();
    let rows = fixture();
    let pairs: Vec<_> = rows.iter().collect();
    let mut wrong = pairs.clone();
    wrong.swap(2, 3);
    f.write(&wrong, 3);
    f.compare("cross-part disorder", false);
    wrong[2] = wrong[3];
    f.write(&wrong, 3);
    f.compare("cross-part duplicate", false);

    for (label, offset) in [
        ("magic", 0),
        ("source", 15),
        ("timestamp", 23),
        ("ordinal", 27),
        ("count", 31),
        ("key length", 32),
        ("value length", 36),
    ] {
        f.write(&pairs, 3);
        f.edit_part(1, true, |body| body[offset] ^= 0xff);
        f.compare(label, false);
    }
    f.write(&pairs, 3);
    f.edit_part(1, true, |b| b.push(0));
    f.compare("trailing bytes", false);
    f.write(&pairs, 3);
    f.edit_part(0, false, |b| *b.last_mut().unwrap() ^= 1);
    f.compare("wrong part digest", false);
    f.write(&pairs, 3);
    let manifest = fs::read(&f.0).unwrap();
    let mut bad = manifest.clone();
    bad[24] ^= 1;
    fs::write(&f.0, bad).unwrap();
    f.compare("wrong manifest digest", false);
    for (label, offset) in [
        ("zero cluster", 15),
        ("zero time", 23),
        ("wrong total", 27),
        ("missing digest", 31),
    ] {
        let mut bad = manifest[..manifest.len() - 32].to_vec();
        bad[offset] = 0;
        f.seal(bad);
        f.compare(label, false);
    }
    fs::write(&f.0, manifest).unwrap();
    fs::remove_file(part_path(&directory(&f.0), 1)).unwrap();
    f.compare("missing part", false);
}

#[test]
fn pin_reads_to_one_manifest() {
    let f = Sample::new();
    let rows = fixture();
    let pairs: Vec<_> = rows.iter().collect();
    let i = rows.keys().position(|k| *k == header(HASH)).unwrap();
    // A different absolute deadline is valid on its own. The pinned
    // digest must catch it at lookup, before the manifest is rechecked.
    let change_deadline = |body: &mut Vec<u8>| {
        let expiry = body.len() - 9;
        body[expiry] ^= 1;
    };
    for reuse in [false, true] {
        f.write(&pairs, 1);
        assert!(verify(&f.0, reuse, || f.edit_part(i, false, change_deadline)).is_err());
    }
    f.write(&pairs, 1);
    f.edit_part(i, true, change_deadline);
    f.compare("independent new deadline", true);

    // Swap a fully valid image after 02 has been consumed. Nothing in the
    // unread header/member ranges changes, so check the manifest again.
    let mut changed = rows.clone();
    changed.get_mut(&marker(STRING)).unwrap()[8] ^= 1;
    for reuse in [false, true] {
        f.write(&pairs, 1);
        assert!(verify(&f.0, reuse, || f
            .write(&changed.iter().collect::<Vec<_>>(), 1))
        .is_err());
    }
    f.compare("independent new String", true);
}
