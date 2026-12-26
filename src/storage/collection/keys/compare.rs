//! Validate every read dependency before preparing any write.
use super::*;
use crate::protocol::{Action, Compare};

impl Plan<'_> {
    pub(in crate::storage::collection) fn compare(
        mut self,
        op: &Compare,
        cluster: u64,
    ) -> Result<(Reply, Updates)> {
        let mut matches = true;
        let mut inputs = Vec::with_capacity(op.terms.len());
        for term in &op.terms {
            let live = self.live_key(&term.name)?;
            matches &= term.version == self.version(&term.name, &live, cluster)?;
            inputs.push(live);
        }
        if !matches {
            return Ok((Reply::Number(0), self.changes));
        }
        for (term, live) in op.terms.iter().zip(inputs) {
            let name = &term.name;
            match &term.action {
                Action::Put(value, expiry) => {
                    let previous = match live {
                        Some(Live::String(ref r)) => Some(r),
                        None => None,
                        _ => return Err(Error::WrongType),
                    };
                    let expires = string::deadline(*expiry, previous, self.now)?;
                    self.replace_string(
                        name,
                        Record {
                            expires,
                            value: value.clone(),
                        },
                    )?;
                }
                Action::Check => {}
                Action::Delete => {
                    if live.is_none() {
                        return Ok((Reply::Number(0), self.changes));
                    }
                    self.erase(name)?;
                }
            }
        }
        Ok((Reply::Number(1), self.changes))
    }
}

impl Store {
    pub(in crate::storage) async fn conditional(
        &self,
        req: &Request,
        op: &Compare,
    ) -> Result<Reply> {
        if let Backend::Memory(db) = &self.backend {
            let mut db = db.lock().await;
            let (reply, changes) = Plan::new(req, self.owner, &db, now_ms()?).compare(op, 0)?;
            apply_memory(&mut db, req.slot, changes)?;
            return Ok(reply);
        }
        let names = op.terms.iter().map(|t| t.name.as_slice()).collect();
        self.write_collection(req, names).await
    }
}
