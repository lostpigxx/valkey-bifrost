//! Measurements for one isolated, serial V1-P4.3 test process only.
//! A fresh reader per case keeps PD cache observations attributable to that case.
use std::ops::Range;
use std::sync::{Arc, Mutex};

use crate::pd::{PdClient, PdRpcClient};
use crate::proto::kvrpcpb::ScanResponse;
use crate::request::plan::handle_region_error;
use crate::request::{Keyspace, Plan, PlanBuilder};
use crate::store::{HasKeyErrors, HasRegionError};
use crate::transaction::lowering::new_scan_request;
use crate::{Error, KvPair, Result, RetryOptions, Timestamp};

#[derive(Clone, Copy, Debug, Default)]
pub struct Routes {
    pub peak: usize,
    pub remaining: usize,
    pub lookups: usize,
}

#[derive(Debug, Default)]
pub struct Stats {
    pub cache_bytes: usize,
    pub calls: usize,
    pub peak: usize,
    pub rows: usize,
    pub epoch_errors: usize,
    pub locks: usize,
    active: usize,
}

static SAMPLE: Mutex<Option<Stats>> = Mutex::new(None);

pub fn begin() {
    assert!(SAMPLE.lock().unwrap().replace(Stats::default()).is_none());
}

pub fn finish() -> Stats {
    let sample = SAMPLE.lock().unwrap().take().unwrap();
    assert_eq!(sample.active, 0);
    sample
}

pub(crate) fn observe(f: impl FnOnce(&mut Stats)) {
    if let Some(sample) = SAMPLE.lock().unwrap().as_mut() {
        f(sample);
    }
}

pub(crate) struct InFlight;

impl InFlight {
    pub fn start() -> Self {
        observe(|s| {
            s.calls += 1;
            s.active += 1;
            s.peak = s.peak.max(s.active);
        });
        Self
    }

    pub fn record(&self, response: &ScanResponse) {
        observe(|s| {
            s.rows += response.pairs.iter().filter(|p| p.error.is_none()).count();
            s.epoch_errors += usize::from(
                response
                    .region_error
                    .as_ref()
                    .is_some_and(|e| e.epoch_not_match.is_some()),
            );
            s.locks += response
                .error
                .iter()
                .chain(response.pairs.iter().filter_map(|p| p.error.as_ref()))
                .filter(|err| err.locked.is_some())
                .count();
        });
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        observe(|s| s.active -= 1);
    }
}

// Return the right edge actually queried, including after a split. On an
// epoch error never hand the old interval to the multi-region retry planner.
pub(crate) async fn page(
    pd: Arc<PdRpcClient>,
    ts: Timestamp,
    range: Range<Vec<u8>>,
    limit: u32,
) -> Result<(Vec<u8>, Vec<KvPair>)> {
    assert!(range.start < range.end && limit > 0);
    let mut retry = RetryOptions::default_optimistic();
    let start = range.start.clone().into();
    loop {
        let region = pd.region_for_key(&start).await?;
        if !region.contains(&start) {
            return Err(Error::StringError("route does not cover cursor".into()));
        }
        let mut end: Vec<u8> = region.end_key().into();
        if end.is_empty() || end > range.end {
            end = range.end.clone();
        }
        let request = new_scan_request(
            (range.start.clone()..end.clone()).into(),
            ts.clone(),
            limit,
            false,
            false,
        );
        let store = pd.clone().map_region_to_store(region).await?;
        let mut response = PlanBuilder::new(pd.clone(), Keyspace::Disable, request)
            .single_region_with_store(store.clone())
            .await?
            .resolve_lock(ts.clone(), retry.lock_backoff.clone(), Keyspace::Disable)
            .plan()
            .execute()
            .await?;
        if let Some(err) = response.error.take() {
            return Err(err.into());
        }
        if let Some(errors) = response.key_errors() {
            return Err(Error::MultipleKeyErrors(errors));
        }
        if let Some(err) = response.region_error() {
            let Some(delay) = retry.region_backoff.next_delay_duration() else {
                return Err(Error::RegionError(Box::new(err)));
            };
            if !handle_region_error(pd.clone(), err, store).await? {
                tokio::time::sleep(delay).await;
            }
            continue;
        }
        // A Region boundary can be exactly last_key || 00. In that case
        // there will be no final empty scan to release this route.
        if response
            .pairs
            .last()
            .is_none_or(|p| end.strip_suffix(&[0]) == Some(p.key.as_slice()))
        {
            pd.invalidate_region_cache(store.region_with_leader.ver_id())
                .await;
        }
        return Ok((end, response.pairs.into_iter().map(Into::into).collect()));
    }
}
