//! Validate every read dependency before preparing any write.
use super::*;
use crate::protocol::{Action, Compare, CompareForm};

impl Plan<'_> {
    pub(in crate::storage::collection) fn compare(
        mut self,
        req: &Request,
        op: &Compare,
        cluster: u64,
    ) -> Result<(Reply, Updates)> {
        let save = if let Operation::Compare(_, Some(id)) = &req.op {
            self.state(&req.key)?;
            let key = receipt::key(self.slot, &req.key, id);
            if let Some(answer) =
                receipt::lookup(&req.op, self.view.get(&key).map(Vec::as_slice), self.now)?
            {
                return Ok((answer, self.changes));
            }
            Some(key)
        } else {
            None
        };
        let applied = self.evaluate_conditions(req, op, cluster)?;
        let answer = if op.form == CompareForm::ApplyVersioned {
            let versions = if applied == 1 {
                self.post_versions(req, op, cluster)?
            } else {
                vec![]
            };
            Reply::Array(vec![Reply::Number(applied), Reply::Array(versions)])
        } else {
            Reply::Number(applied)
        };
        if let Some(key) = save {
            if self.changes.is_empty() {
                self.advance_meta(&req.key)?;
            }
            self.changes
                .insert(key, Some(receipt::encode_compare(op, &answer)?));
        }
        let bytes: usize = self
            .changes
            .iter()
            .map(|(k, v)| k.len() + v.as_ref().map_or(0, Vec::len))
            .sum();
        if bytes > 6 * crate::protocol::MAX_VALUE {
            return Err(Error::TooLarge);
        }
        Ok((answer, self.changes))
    }

    // Derive the response from the exact buffered mutations. A second
    // snapshot could observe a later writer, an expiry or a handoff.
    fn post_versions(&self, req: &Request, op: &Compare, cluster: u64) -> Result<Vec<Reply>> {
        let mut rows: Map = self
            .changes
            .iter()
            .filter_map(|(k, v)| v.as_ref().map(|v| (k.clone(), v.clone())))
            .collect();
        // A pre-existing root was read under lock but is not rewritten.
        let root = slot_key(self.slot);
        if let Some(authority) = self.view.get(&root) {
            rows.insert(root, authority.clone());
        }
        if let Some(incarnation) = self.view.get([8u8].as_slice()) {
            rows.insert(vec![8], incarnation.clone());
        }
        let post = Plan::new(req, self.owner, &rows, self.now);
        op.terms
            .iter()
            .map(|term| {
                let name = &term.name;
                let version = if term.action == Action::Check {
                    term.version
                } else {
                    post.version(name, &post.live_key(name)?, cluster)?
                };
                Ok(Reply::Value(Some(version.encode(name))))
            })
            .collect()
    }

    fn evaluate_conditions(&mut self, req: &Request, op: &Compare, cluster: u64) -> Result<i64> {
        let mut matches = true;
        let mut inputs = Vec::with_capacity(op.terms.len());
        for term in &op.terms {
            let live = self.live_key(&term.name)?;
            matches &= term.version == self.version(&term.name, &live, cluster)?;
            match term.action {
                Action::Deadline(_) | Action::Delete if live.is_none() => matches = false,
                Action::Deadline(None) if term.version.expires == 0 => matches = false,
                _ => {}
            }
            inputs.push(live);
        }
        if !matches {
            return Ok(0);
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
                Action::Field(field, value) => {
                    let h = match live {
                        Some(Live::Collection(h)) if h.kind == Kind::Hash => Some(h),
                        None => None,
                        _ => return Err(Error::WrongType),
                    };
                    let write = crate::protocol::HashOp::Set(
                        [(field.clone(), value.clone())].into(),
                        false,
                    );
                    let (_, updates) = hash::change(req, &write, self.state(name)?, h, self.view)?;
                    self.changes.extend(updates);
                    self.ensure_root();
                }
                Action::Check => {}
                Action::Delete => self.erase(name)?,
                Action::Deadline(after) => {
                    let expires = match after {
                        None => 0,
                        Some(ms) => {
                            string::deadline(crate::protocol::Expiry::After(*ms), None, self.now)?
                        }
                    };
                    match live.ok_or(Error::Corrupt)? {
                        Live::String(mut record) => {
                            record.expires = expires;
                            self.replace_string(name, record)?;
                        }
                        Live::Collection(mut header) => {
                            header.expires = expires;
                            self.advance(name)?;
                            self.publish(name, header)?;
                        }
                    }
                }
            }
        }
        Ok(1)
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
            let (reply, changes) =
                Plan::new(req, self.owner, &db, now_ms()?).compare(req, op, 0)?;
            apply_memory(&mut db, req.slot, changes)?;
            return Ok(reply);
        }
        let names = op.terms.iter().map(|t| t.name.as_slice()).collect();
        self.write_collection(req, names).await
    }
}
