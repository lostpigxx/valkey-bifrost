//! A bounded portable image spanning multiple files. Logical validation is
//! global: a stripe, object header, field and reverse index may all be apart.
use super::*;
use ring::digest::{digest, SHA256};
use std::path::Path;
use std::{fs, io::Read};

#[cfg(test)]
mod file_probe;

pub(super) const ROWS: usize = 1 << 20;
pub(super) const BYTES: usize = 512 << 20;
const PART_ROWS: usize = 8192;
const PART_BYTES: usize = 4 << 20;
const MAX_PARTS: usize = 512;
const LOADING: &[u8] = b"LOAD36";
pub const MAGIC: &[u8; 8] = b"BFSHARD1";
const PART: &[u8; 8] = b"BFPART01";
type Hash = [u8; 32];
type Row<'a> = (&'a Vec<u8>, &'a Vec<u8>);

fn hash(data: &[u8]) -> Hash {
    digest(&SHA256, data).as_ref().try_into().unwrap()
}

fn source_id(source: (u64, u64)) -> Vec<u8> {
    [source.0.to_be_bytes(), source.1.to_be_bytes()].concat()
}

fn source_pair(data: &[u8]) -> (u64, u64) {
    (
        u64::from_be_bytes(data[..8].try_into().unwrap()),
        u64::from_be_bytes(data[8..16].try_into().unwrap()),
    )
}

fn bounded(path: &Path, max: usize) -> std::result::Result<Vec<u8>, String> {
    let mut bytes = Vec::new();
    if !path
        .symlink_metadata()
        .map_err(|e| e.to_string())?
        .is_file()
    {
        return Err("expected regular file".into());
    }
    fs::File::open(path)
        .and_then(|file| file.take(max as u64 + 1).read_to_end(&mut bytes))
        .map_err(|e| e.to_string())?;
    if bytes.len() > max {
        return Err("oversized shard file".into());
    }
    Ok(bytes)
}

fn directory(path: &Path) -> std::path::PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".parts");
    name.into()
}

fn part_path(dir: &Path, n: usize) -> std::path::PathBuf {
    dir.join(format!("{n:04}.bfpart"))
}

fn part(source: (u64, u64), i: usize, rows: &[Row<'_>]) -> Vec<u8> {
    let mut out = PART.to_vec();
    out.extend(source_id(source));
    out.extend((i as u32).to_be_bytes());
    out.extend((rows.len() as u32).to_be_bytes());
    for (key, value) in rows {
        out.extend((key.len() as u32).to_be_bytes());
        out.extend((value.len() as u32).to_be_bytes());
        out.extend_from_slice(key);
        out.extend_from_slice(value);
    }
    out
}

fn batch(rows: &[Row<'_>], max: usize) -> usize {
    let mut size = 32;
    rows.iter()
        .take(max)
        .take_while(|(k, v)| {
            size += 8 + k.len() + v.len();
            size <= PART_BYTES
        })
        .count()
}

pub struct Image {
    archive: Archive,
    seal: Hash,
}

pub fn load(path: &Path) -> std::result::Result<Image, String> {
    let data = bounded(path, 64 + 32 * MAX_PARTS)?;
    let dir = directory(path);
    if !dir.symlink_metadata().map_err(|e| e.to_string())?.is_dir()
        || data.len() < 64
        || &data[..8] != MAGIC
        || hash(&data[..data.len() - 32]) != data[data.len() - 32..]
    {
        return Err("invalid shard manifest".into());
    }
    let source = source_pair(&data[8..]);
    let mut input = &data[24..data.len() - 32];
    let mut archive = Archive::default();
    let mut bytes = FRAMING;
    let mut decode = || -> Result<()> {
        let count = length(&mut input)?;
        let parts = length(&mut input)?;
        if source.0 == 0
            || source.1 == 0
            || count > ROWS
            || parts > MAX_PARTS
            || input.len() != parts * 32
        {
            return Err(Error::Corrupt);
        }
        for i in 0..parts {
            let body = bounded(&part_path(&dir, i), PART_BYTES).map_err(|_| Error::Corrupt)?;
            if body.len() < 32
                || hash(&body) != take(&mut input, 32)?
                || &body[..8] != PART
                || source_pair(&body[8..]) != source
            {
                return Err(Error::Corrupt);
            }
            let mut b = &body[24..];
            if length(&mut b)? != i {
                return Err(Error::Corrupt);
            }
            let n = length(&mut b)?;
            bytes += b.len();
            if !(1..=PART_ROWS).contains(&n) || archive.count() + n > count || bytes > BYTES {
                return Err(Error::ShardLimit);
            }
            for _ in 0..n {
                let k = length(&mut b)?;
                let v = length(&mut b)?;
                let key = take(&mut b, k)?;
                let value = take(&mut b, v)?;
                if archive
                    .rows
                    .last_key_value()
                    .is_some_and(|(prev, _)| prev.as_slice() >= key)
                {
                    return Err(Error::Corrupt);
                }
                archive.rows.insert(key.to_vec(), value.to_vec());
            }
            if !b.is_empty() {
                return Err(Error::Corrupt);
            }
        }
        if archive.count() != count {
            return Err(Error::Corrupt);
        }
        archive.validate()
    };
    decode().map_err(|e| e.message())?;
    Ok(Image {
        archive,
        seal: hash(&data),
    })
}

impl Store {
    async fn source(&self) -> Result<(u64, u64)> {
        let client = self.client().await?;
        Ok((
            client.cluster_id().await,
            client
                .current_timestamp()
                .await
                .map_err(unavailable)?
                .version(),
        ))
    }

    pub async fn verify_shards(&self, image: &Image) -> Result<bool> {
        Ok(self
            .scan_namespace(None, Some(self.source().await?))
            .await?
            .0
            == image.archive)
    }

    pub async fn export_shards(
        &self,
        path: &Path,
        resume: bool,
    ) -> std::result::Result<usize, String> {
        let dir = directory(path);
        let anchor = dir.join("source");
        if path.try_exists().map_err(|e| e.to_string())? {
            return Err("manifest already exists, verify independently".into());
        }
        let source = if resume {
            if !dir.symlink_metadata().map_err(|e| e.to_string())?.is_dir() {
                return Err("expected export directory".into());
            }
            let data = bounded(&anchor, 48)?;
            if data.len() != 48 || hash(&data[..16]) != data[16..] {
                return Err("invalid export checkpoint".into());
            }
            source_pair(&data)
        } else {
            let source = self.source().await.map_err(|e| e.message())?;
            fs::create_dir(&dir).map_err(|e| e.to_string())?;
            let mut data = source_id(source);
            data.extend(hash(&data));
            publish(&anchor, &data).await?;
            sync_parent(&dir)?;
            source
        };
        let (archive, _) = self
            .scan_namespace(None, Some(source))
            .await
            .map_err(|e| e.message())?;
        let mut manifest = MAGIC.to_vec();
        manifest.extend(source_id(source));
        manifest.extend((archive.count() as u32).to_be_bytes());
        manifest.extend(0u32.to_be_bytes());
        let rows = archive.rows.iter().collect::<Vec<_>>();
        let mut rest = &rows[..];
        let mut i = 0;
        while !rest.is_empty() {
            let n = batch(rest, PART_ROWS);
            if n == 0 || i >= MAX_PARTS {
                return Err(Error::ShardLimit.message().into());
            }
            let body = part(source, i, &rest[..n]);
            let file = part_path(&dir, i);
            if resume && file.try_exists().map_err(|e| e.to_string())? {
                if bounded(&file, PART_BYTES)? != body {
                    return Err("different staged part".into());
                }
                sync_parent(&file)?;
            } else {
                publish(&file, &body).await?;
            }
            manifest.extend(hash(&body));
            rest = &rest[n..];
            i += 1;
            #[cfg(feature = "fault-injection")]
            tikv_client::test_gate::pause("export_part").await;
        }
        manifest[28..32].copy_from_slice(&(i as u32).to_be_bytes());
        manifest.extend(hash(&manifest));
        // Publication is the last step. A part damaged after its own write
        // must not produce a successful export or a complete root.
        for (index, expected) in manifest[32..manifest.len() - 32]
            .as_chunks::<32>()
            .0
            .iter()
            .enumerate()
        {
            if hash(&bounded(&part_path(&dir, index), PART_BYTES)?) != *expected {
                return Err("damaged part before publication".into());
            }
        }
        publish(path, &manifest).await?;
        Ok(archive.count())
    }
}

fn sync_parent(path: &Path) -> std::result::Result<(), String> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    fs::File::open(parent)
        .and_then(|dir| dir.sync_all())
        .map_err(|e| e.to_string())
}

/// Hard-link publication cannot replace an existing backup, even in a race.
pub async fn publish(path: &Path, bytes: &[u8]) -> std::result::Result<(), String> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let temp = path.with_extension(format!(
        "building-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| e.to_string())?
            .as_nanos()
    ));
    let mut file = fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&temp)
        .map_err(|e| e.to_string())?;
    file.write_all(bytes).map_err(|e| e.to_string())?;
    #[cfg(feature = "fault-injection")]
    tikv_client::test_gate::pause("file_written").await;
    file.sync_all().map_err(|e| e.to_string())?;
    #[cfg(feature = "fault-injection")]
    tikv_client::test_gate::pause("file_synced").await;
    fs::hard_link(&temp, path).map_err(|e| e.to_string())?;
    #[cfg(feature = "fault-injection")]
    tikv_client::test_gate::pause("file_linked").await;
    fs::remove_file(&temp).map_err(|e| e.to_string())?;
    sync_parent(path)?;
    #[cfg(feature = "fault-injection")]
    tikv_client::test_gate::pause("directory_synced").await;
    Ok(())
}

impl Image {
    pub fn count(&self) -> usize {
        self.archive.count()
    }

    fn progress(&self, count: usize) -> Vec<u8> {
        [LOADING, &self.seal, &(count as u32).to_be_bytes()].concat()
    }

    /// Verify the complete staged prefix, including absence of unrelated keys.
    /// No sweep or stale-collection filtering is allowed on the target.
    async fn prefix(
        &self,
        client: &TransactionClient,
        resume: bool,
    ) -> Result<(usize, Option<Vec<u8>>)> {
        let ts = client.current_timestamp().await.map_err(unavailable)?;
        let version = ts.version();
        let mut snap = client.snapshot(ts, TransactionOptions::new_optimistic().read_only());
        let raw = snap.get(vec![8u8]).await.map_err(unavailable)?;
        let n = if resume {
            let data = raw.as_deref().ok_or(Error::Corrupt)?;
            let mut suffix = data
                .strip_prefix(&self.progress(0)[..LOADING.len() + 32])
                .ok_or(Error::Corrupt)?;
            let n = length(&mut suffix)?;
            if !suffix.is_empty() || n > self.count() {
                return Err(Error::Corrupt);
            }
            n
        } else {
            if stamp::incarnation(raw.as_ref())? >= version {
                return Err(Error::Corrupt);
            }
            0
        };
        let mut expected = self.archive.rows.iter().take(n);
        let mut start = vec![1u8];
        loop {
            let mut empty = true;
            for KvPair(key, v) in snap
                .scan(start.clone()..vec![8u8], 8)
                .await
                .map_err(unavailable)?
            {
                let k: Vec<u8> = key.into();
                if expected.next() != Some((&k, &v)) {
                    return Err(Error::NotEmpty);
                }
                start = k;
                start.push(0);
                empty = false;
            }
            if empty {
                break;
            }
        }
        if expected.next().is_some()
            || snap
                .scan_keys(vec![8u8, 0]..vec![9u8], 1)
                .await
                .map_err(unavailable)?
                .next()
                .is_some()
        {
            return Err(Error::Corrupt);
        }
        check_snapshot(client, version).await?;
        Ok((n, raw))
    }
}

impl Store {
    /// Only for stopped, empty storage. Serialize with single-file import via
    /// the incarnation key. Progress and rows always commit in the same txn.
    pub async fn restore_shards(&self, image: &Image, resume: bool) -> Result<()> {
        let client = self.offline_client().await?;
        let (mut n, mut raw) = image.prefix(client, resume).await?;
        let rows = image.archive.rows.iter().collect::<Vec<_>>();
        if !resume {
            let gate = image.progress(0);
            #[cfg(feature = "fault-injection")]
            tikv_client::test_gate::pause("import_empty").await;
            self.stage_rows(client, raw, Some(gate.clone()), &[])
                .await?;
            raw = Some(gate);
        }
        while n < rows.len() {
            let end = n + batch(&rows[n..], 128);
            if end == n {
                return Err(Error::ShardLimit);
            }
            let gate = image.progress(end);
            self.stage_rows(client, raw, Some(gate.clone()), &rows[n..end])
                .await?;
            n = end;
            raw = Some(gate);
            #[cfg(feature = "fault-injection")]
            tikv_client::test_gate::pause("import_part").await;
        }
        if image.prefix(client, true).await? != (n, raw.clone()) {
            return Err(Error::Corrupt);
        }
        #[cfg(feature = "fault-injection")]
        tikv_client::test_gate::pause("import_validated").await;
        self.stage_rows(client, raw, None, &[]).await
    }

    async fn stage_rows(
        &self,
        client: &TransactionClient,
        expected: Option<Vec<u8>>,
        next: Option<Vec<u8>>,
        rows: &[Row<'_>],
    ) -> Result<()> {
        let mut tx = begin(client).await?;
        let staged = async {
            let opening = rows.is_empty() && next.is_some();
            if opening {
                recovery::exclude_creators(&mut tx).await?;
            }
            if tx.get_for_update(vec![8u8]).await.map_err(unavailable)? != expected {
                return Err(Error::NotEmpty);
            }
            if opening {
                check_empty(
                    client,
                    client.current_timestamp().await.map_err(unavailable)?,
                )
                .await?;
            }
            if !rows.is_empty()
                && !tx
                    .batch_get_for_update(rows.iter().map(|(k, _)| (*k).clone()))
                    .await
                    .map_err(unavailable)?
                    .is_empty()
            {
                return Err(Error::NotEmpty);
            }
            let stamp = match next {
                Some(v) => v,
                None => client
                    .current_timestamp()
                    .await
                    .map_err(unavailable)?
                    .version()
                    .to_be_bytes()
                    .to_vec(),
            };
            let mut changes = vec![Mutation::Put(vec![8u8].into(), stamp)];
            changes.extend(
                rows.iter()
                    .map(|(k, v)| Mutation::Put((*k).clone().into(), (*v).clone())),
            );
            self.metrics.stage(&mut tx, changes)
        }
        .await;
        finish(&self.metrics, tx, staged).await
    }
}

impl Store {
    /// Diagnostic only. No generation observed here authorizes a resume.
    pub async fn recovery_status(&self) -> Result<String> {
        let client = self.offline_client().await?;
        let ts = client.current_timestamp().await.map_err(unavailable)?;
        let mut view = client.snapshot(ts, TransactionOptions::new_optimistic().read_only());
        let raw = view.get(vec![8u8]).await.map_err(unavailable)?;
        let cluster = client.cluster_id().await;
        if let Some(bytes) = raw.as_deref().and_then(|b| b.strip_prefix(LOADING)) {
            if bytes.len() != 36 {
                return Err(Error::Corrupt);
            }
            let mut tail = &bytes[32..];
            let count = length(&mut tail)?;
            if count > ROWS {
                return Err(Error::Corrupt);
            }
            use std::fmt::Write;
            let mut seal = String::new();
            for n in &bytes[..32] {
                write!(seal, "{n:02x}").unwrap();
            }
            Ok(format!(
                "cluster={cluster} state=isolated rows={count} manifest={seal}"
            ))
        } else {
            let id = stamp::incarnation(raw.as_ref())?;
            Ok(format!("cluster={cluster} state=ready incarnation={id}"))
        }
    }
}
