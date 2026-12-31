//! Test-only V1-P4.4 file preflight. No database, import, or output image.
//! All repeated reads are checked against the original manifest.
use super::*;
use crate::protocol::{Score, MAX_FIELD, MAX_KEY, MAX_VALUE};
use object::{Header, Kind};
use std::cell::Cell;

mod cases;

#[derive(Default, Debug, Clone, Copy)]
struct Stats {
    reads: usize,
    bytes: u64,
    live: usize,
    peak: usize,
    index_keys: usize,
    lookup_reads: usize,
    lookup_bytes: u64,
    stripes: usize,
    score_bytes: usize,
}

struct Files {
    dir: std::path::PathBuf,
    manifest: Vec<u8>,
    stats: Cell<Stats>,
}

struct Page<'a> {
    data: Box<[u8]>,
    files: &'a Files,
}

impl Drop for Page<'_> {
    fn drop(&mut self) {
        self.files.stats.update(|mut s| {
            s.live -= self.data.len();
            s
        });
    }
}

impl Files {
    fn open(path: &Path) -> Result<Self> {
        let manifest = bounded(path, 64 + 32 * MAX_PARTS).map_err(|_| Error::Corrupt)?;
        let dir = directory(path);
        if !dir.symlink_metadata().is_ok_and(|m| m.is_dir())
            || manifest.len() < 64
            || &manifest[..8] != MAGIC
            || hash(&manifest[..manifest.len() - 32]) != manifest[manifest.len() - 32..]
        {
            return Err(Error::Corrupt);
        }
        let (cluster, ts) = source_pair(&manifest[8..]);
        let mut input = &manifest[24..manifest.len() - 32];
        let count = length(&mut input)?;
        let n = length(&mut input)?;
        if cluster == 0 || ts == 0 || count > ROWS || n > MAX_PARTS || input.len() != n * 32 {
            return Err(Error::Corrupt);
        }
        Ok(Self {
            dir,
            manifest,
            stats: Cell::default(),
        })
    }

    fn read(&self, i: usize) -> Result<Page<'_>> {
        let expected = self.manifest[32..self.manifest.len() - 32]
            .get(i * 32..i * 32 + 32)
            .ok_or(Error::Corrupt)?;
        let path = part_path(&self.dir, i);
        let meta = path.symlink_metadata().map_err(|_| Error::Corrupt)?;
        if !meta.is_file() || !(32..=PART_BYTES as u64).contains(&meta.len()) {
            return Err(Error::Corrupt);
        }
        // Allocate exactly the bounded file size. Reject truncation or growth.
        let mut file = fs::File::open(path).map_err(|_| Error::Corrupt)?;
        let mut data = vec![0; meta.len() as usize].into_boxed_slice();
        file.read_exact(&mut data).map_err(|_| Error::Corrupt)?;
        if file.read(&mut [0]).map_err(|_| Error::Corrupt)? != 0
            || hash(&data) != expected
            || &data[..8] != PART
            || data[8..24] != self.manifest[8..24]
            || length(&mut &data[24..])? != i
        {
            return Err(Error::Corrupt);
        }
        self.stats.update(|mut s| {
            s.reads += 1;
            s.bytes += data.len() as u64;
            s.live += data.len();
            assert!(s.live <= 4 * PART_BYTES);
            s.peak = s.peak.max(s.live);
            s
        });
        Ok(Page { data, files: self })
    }
}

type Pair<'a> = (&'a [u8], &'a [u8]);

fn row<'a>(input: &mut &'a [u8]) -> Result<Pair<'a>> {
    let k = length(input)?;
    let v = length(input)?;
    Ok((take(input, k)?, take(input, v)?))
}

fn slot(key: &[u8]) -> u16 {
    u16::from_be_bytes([key[1], key[2]])
}

#[derive(Default, Clone, Copy)]
struct Span {
    part: usize,
    offset: usize,
    count: usize,
}

#[derive(Default)]
struct Index {
    spans: [Span; 8],
    // Last full 04 key in each part containing headers, in physical order.
    headers: Vec<(Vec<u8>, usize)>,
}

impl Index {
    fn build(files: &Files) -> Result<Self> {
        let mut index = Self::default();
        let mut previous = Vec::new();
        let mut total = FRAMING;
        let mut count = 0;
        let expected = length(&mut &files.manifest[24..])?;
        for i in 0..(files.manifest.len() - 64) / 32 {
            let page = files.read(i)?;
            let mut input = &page.data[28..];
            let n = length(&mut input)?;
            total += input.len();
            count += n;
            if !(1..=PART_ROWS).contains(&n) || total > BYTES || count > expected {
                return Err(Error::ShardLimit);
            }
            let mut last_header = None;
            for _ in 0..n {
                let offset = page.data.len() - input.len();
                let (key, _) = row(&mut input)?;
                if key.len() < 3
                    || !(1..=7).contains(&key[0])
                    || slot(key) >= 16384
                    || previous.as_slice() >= key
                {
                    return Err(Error::Corrupt);
                }
                // Do not retain malformed, part-sized keys in the index.
                match key[0] {
                    1 if key.len() > 4 => return Err(Error::Corrupt),
                    2 | 4 if key.len() > 3 + MAX_KEY => return Err(Error::Corrupt),
                    3 if key.len() > 5 + MAX_KEY + 72 => return Err(Error::Corrupt),
                    4 => last_header = Some(key),
                    5..=7 => {
                        object::field_parts(key)?;
                    }
                    _ => {}
                }
                let span = &mut index.spans[key[0] as usize];
                if span.count == 0 {
                    span.part = i;
                    span.offset = offset;
                }
                span.count += 1;
                previous.clear();
                previous.extend_from_slice(key);
            }
            if !input.is_empty() {
                return Err(Error::Corrupt);
            }
            if let Some(key) = last_header {
                index.headers.push((key.to_vec(), i));
            }
        }
        if count != expected {
            return Err(Error::Corrupt);
        }
        files.stats.update(|mut s| {
            s.index_keys = index.headers.iter().map(|(k, _)| k.len()).sum();
            s
        });
        Ok(index)
    }
}

struct Cursor<'a> {
    files: &'a Files,
    span: Span,
    page: Option<Page<'a>>,
}

impl<'a> Cursor<'a> {
    fn new(files: &'a Files, index: &Index, kind: usize) -> Self {
        Self {
            files,
            span: index.spans[kind],
            page: None,
        }
    }

    fn next(&mut self) -> Result<Option<Pair<'_>>> {
        let s = &mut self.span;
        if s.count == 0 {
            self.page = None;
            return Ok(None);
        }
        if self.page.as_ref().is_some_and(|p| p.data.len() == s.offset) {
            self.page = None;
            s.part += 1;
            s.offset = 32;
        }
        if self.page.is_none() {
            self.page = Some(self.files.read(s.part)?);
        }
        let page = &self.page.as_ref().unwrap().data;
        let mut data = &page[s.offset..];
        let pair = row(&mut data)?;
        s.offset = page.len() - data.len();
        s.count -= 1;
        Ok(Some(pair))
    }
}

// Synchronize the four individually slot-ordered ranges. Only the current
// slot's authority (one root and at most 256 stripes) needs to be materialized.
fn metadata(files: &Files, index: &Index) -> Result<()> {
    let mut roots = Cursor::new(files, index, 1);
    let mut data = Cursor::new(files, index, 2);
    let mut receipts = Cursor::new(files, index, 3);
    let mut headers = Cursor::new(files, index, 4);
    let mut meta = roots.next()?;
    let mut value = data.next()?;
    let mut receipt = receipts.next()?;
    while let Some((key, _)) = meta {
        let s = slot(key);
        let mut map = Map::new();
        while let Some((k, raw)) = meta.filter(|(k, _)| slot(k) == s) {
            if !matches!((k.len(), raw.len()), (3, 16) | (4, 24)) {
                return Err(Error::Corrupt);
            }
            map.insert(k.to_vec(), raw.to_vec());
            meta = roots.next()?;
        }
        let auth = Authority::decode(s, map)?;
        files.stats.update(|mut st| {
            st.stripes = st.stripes.max(auth.active.len());
            st
        });
        let mut revisions = [0; 256];
        for (k, state) in auth.active {
            revisions[k[3] as usize] = state.revision;
        }
        let state = |name: &[u8]| {
            let revision = revisions[stripe(name) as usize];
            if revision == 0 || key_slot(name) != s {
                return Err(Error::Corrupt);
            }
            Ok(State {
                owner: auth.total.owner,
                revision,
            })
        };
        while let Some((k, raw)) = value.filter(|(k, _)| slot(k) == s) {
            let authority = state(&k[3..])?;
            if object::is_collection(Some(raw)) {
                let (header, body) = headers.next()?.ok_or(Error::Corrupt)?;
                if header[1..] != k[1..] {
                    return Err(Error::Corrupt);
                }
                Header::checked(Some(body), authority, Some(raw))?;
            } else {
                sweep::entry(k, raw)?;
            }
            value = data.next()?;
        }
        while let Some((k, raw)) = receipt.filter(|(k, _)| slot(k) == s) {
            state(sweep::entry(k, raw)?.0)?;
            receipt = receipts.next()?;
        }
    }
    if value.is_some() || receipt.is_some() || headers.next()?.is_some() {
        return Err(Error::Corrupt);
    }
    Ok(())
}

// The checked marker and authority for this exact header were established
// in metadata(). Only reuse bytes already checked against the pinned digest.
fn lookup<'a>(
    files: &'a Files,
    index: &Index,
    cached: &mut Option<(usize, Page<'a>)>,
    slot: u16,
    name: &[u8],
) -> Result<Header> {
    let key = object::header_key(slot, name);
    let pos = index.headers.partition_point(|(last, _)| last < &key);
    let (_, part) = index.headers.get(pos).ok_or(Error::Corrupt)?;
    if cached.as_ref().is_none_or(|(i, _)| i != part) {
        *cached = None;
        let page = files.read(*part)?;
        files.stats.update(|mut s| {
            s.lookup_reads += 1;
            s.lookup_bytes += page.data.len() as u64;
            s
        });
        *cached = Some((*part, page));
    }
    let (_, page) = cached.as_ref().unwrap();
    let mut input = &page.data[32..];
    while !input.is_empty() {
        let (k, v) = row(&mut input)?;
        if k == key {
            return Header::parse(Some(v));
        }
        if k > key.as_slice() {
            break;
        }
    }
    Err(Error::Corrupt)
}

// A given header allows either 05 or 07, never both. Each such stream
// groups equal (slot, length, name) contiguously. A generation change
// within a group must fail, even when the old generation has a full set.
fn members(files: &Files, index: &Index, reuse: bool) -> Result<()> {
    let mut reverse = Cursor::new(files, index, 6);
    let mut cached = None;
    let mut groups = 0;
    for kind in [5, 7] {
        let mut stream = Cursor::new(files, index, kind);
        let mut item = stream.next()?;
        while let Some((first, _)) = item {
            let s = slot(first);
            let name = object::field_parts(first)?.0.to_vec();
            let h = lookup(files, index, &mut cached, s, &name)?;
            if !reuse {
                cached = None;
            }
            if (kind == 7) != (h.kind == Kind::List) {
                return Err(Error::Corrupt);
            }
            let mut count = 0;
            let mut bytes = h.bytes as usize;
            let mut scores = Vec::new();
            let mut score_bytes = 0;
            while let Some((key, raw)) = item {
                let (current, generation, field) = object::field_parts(key)?;
                if s != slot(key) || current != name {
                    break;
                }
                if generation != h.generation || count >= h.count as usize || raw.len() > MAX_VALUE
                {
                    return Err(Error::Corrupt);
                }
                match h.kind {
                    Kind::List if object::position(field)? != count || raw.len() > MAX_FIELD => {
                        return Err(Error::Corrupt)
                    }
                    Kind::Set if !raw.is_empty() => return Err(Error::Corrupt),
                    Kind::ZSet => {
                        let score = Score::decode(raw)?;
                        scores.push((score, field.to_vec()));
                        score_bytes += raw.len() + field.len();
                    }
                    _ => {}
                }
                let used = raw.len() + if kind == 7 { 0 } else { field.len() };
                bytes = bytes.checked_sub(used).ok_or(Error::Corrupt)?;
                count += 1;
                item = stream.next()?;
            }
            if count != h.count as usize || bytes != 0 {
                return Err(Error::Corrupt);
            }
            files.stats.update(|mut st| {
                st.score_bytes = st.score_bytes.max(score_bytes);
                st
            });
            scores.sort_unstable();
            for (score, member) in scores {
                let (key, raw) = reverse.next()?.ok_or(Error::Corrupt)?;
                if !raw.is_empty()
                    || key != object::order_key(s, &name, h.generation, score, &member)
                {
                    return Err(Error::Corrupt);
                }
            }
            groups += 1;
        }
    }
    // The distinct matched groups form a subset of all checked headers.
    // Equality rules out a missing whole group, including a missing list.
    if groups != index.spans[4].count || reverse.next()?.is_some() {
        return Err(Error::Corrupt);
    }
    Ok(())
}

fn verify(path: &Path, reuse: bool, before_members: impl FnOnce()) -> Result<Stats> {
    let files = Files::open(path)?;
    let index = Index::build(&files)?;
    metadata(&files, &index)?;
    before_members();
    members(&files, &index, reuse)?;
    if Files::open(path)?.manifest != files.manifest {
        return Err(Error::Corrupt);
    }
    let stats = files.stats.get();
    assert_eq!(stats.live, 0);
    Ok(stats)
}
