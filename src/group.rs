//! FIFO admission for a local write lane. The active ticket owns the lane
//! through commit. No timer, detached task or outstanding work after teardown.
use crate::protocol::{Error, Operation, Reply, Request, Result};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Instant;
use tokio::sync::oneshot;

const LIMIT: usize = 64;
type Answer = Result<Reply>;

enum Signal {
    Run,
    Done(Answer),
}

struct Waiter {
    queued: Instant,
    id: u64,
    increment: Option<(Vec<u8>, i64)>,
    send: oneshot::Sender<Signal>,
}

#[derive(Default)]
struct Queue {
    next: u64,
    active: Option<u64>,
    waiting: VecDeque<Waiter>,
}

#[derive(Default)]
pub struct Lane(Mutex<Queue>);

pub(crate) struct Ticket {
    lane: Arc<Lane>,
    id: u64,
}

pub struct Batch {
    pub(crate) ticket: Arc<Ticket>,
    followers: Vec<(i64, oneshot::Sender<Signal>, Instant)>,
}

pub enum Admission {
    Lead(Batch),
    Finished(Answer),
}

impl Lane {
    fn queue(&self) -> MutexGuard<'_, Queue> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn enqueue(self: &Arc<Self>, req: &Request) -> (Ticket, Option<oneshot::Receiver<Signal>>) {
        self.enqueue_locked(req, &mut self.queue())
    }

    fn enqueue_locked(
        self: &Arc<Self>,
        req: &Request,
        q: &mut Queue,
    ) -> (Ticket, Option<oneshot::Receiver<Signal>>) {
        q.next = q.next.wrapping_add(1);
        let id = q.next;
        let ticket = Ticket {
            lane: self.clone(),
            id,
        };
        if q.active.is_none() {
            q.active = Some(id);
            return (ticket, None);
        }
        let increment = match req.op {
            Operation::IncrBy(n) => Some((req.key.clone(), n)),
            _ => None,
        };
        let (send, recv) = oneshot::channel();
        q.waiting.push_back(Waiter {
            queued: Instant::now(),
            id,
            increment,
            send,
        });
        (ticket, Some(recv))
    }

    // Lock queues in increasing lane index order, reserve all positions before
    // awaiting any of them. Overlapping MSETs cannot form a wait cycle or let
    // later increments join a group across the reservation.
    pub(crate) async fn enter_all(
        lanes: &[Arc<Self>],
        indices: &std::collections::BTreeSet<usize>,
        req: &Request,
    ) -> Result<Vec<Ticket>> {
        let pending = {
            let mut queues: Vec<_> = indices.iter().map(|&i| lanes[i].queue()).collect();
            indices
                .iter()
                .zip(&mut queues)
                .map(|(&i, q)| lanes[i].enqueue_locked(req, q))
                .collect::<Vec<_>>()
        };
        let mut tickets = Vec::with_capacity(pending.len());
        for (ticket, recv) in pending {
            if let Some(recv) = recv {
                if !matches!(recv.await, Ok(Signal::Run)) {
                    return Err(Error::Unknown);
                }
            }
            tickets.push(ticket);
        }
        Ok(tickets)
    }

    pub async fn enter(self: &Arc<Self>, req: &Request) -> Admission {
        let (ticket, recv) = self.enqueue(req);
        let mut followers = vec![];
        if let Some(recv) = recv {
            match recv.await {
                Ok(Signal::Done(answer)) => return Admission::Finished(answer),
                // The leader timed out or panicked with a possibly submitted write.
                Err(_) => return Admission::Finished(Err(Error::Unknown)),
                Ok(Signal::Run) => {}
            }
            if matches!(req.op, Operation::IncrBy(_)) {
                let mut q = self.queue();
                while followers.len() + 1 < LIMIT {
                    let Some(next) = q.waiting.front() else { break };
                    let Some((key, delta)) = &next.increment else {
                        break;
                    };
                    if *key != req.key {
                        break;
                    }
                    let delta = *delta;
                    let next = q.waiting.pop_front().unwrap();
                    followers.push((delta, next.send, next.queued));
                }
            }
        }
        Admission::Lead(Batch {
            ticket: Arc::new(ticket),
            followers,
        })
    }
}

// Cancellation before selection removes the waiter. Once selected, the
// leader alone owns the deltas and their fate, even if a receiver disappears.
impl Drop for Ticket {
    fn drop(&mut self) {
        let mut q = self.lane.queue();
        if q.active == Some(self.id) {
            let next = q.waiting.pop_front();
            q.active = next.as_ref().map(|n| n.id);
            drop(q);
            if let Some(next) = next {
                let _ = next.send.send(Signal::Run);
            }
        } else if let Some(pos) = q.waiting.iter().position(|w| w.id == self.id) {
            q.waiting.remove(pos);
        }
    }
}

impl Batch {
    pub fn follower_starts(&self) -> impl Iterator<Item = Instant> + '_ {
        self.followers.iter().map(|f| f.2)
    }

    pub fn deltas(&self) -> impl Iterator<Item = i64> + '_ {
        self.followers.iter().map(|f| f.0)
    }

    pub fn complete(self, outcome: Result<Vec<Answer>>) -> Answer {
        match outcome {
            Ok(replies) => {
                assert_eq!(replies.len(), 1 + self.followers.len());
                let mut replies = replies.into_iter();
                let first = replies.next().unwrap();
                for ((_, send, _), reply) in self.followers.into_iter().zip(replies) {
                    let _ = send.send(Signal::Done(reply));
                }
                first
            }
            Err(e) => {
                for (_, send, _) in self.followers {
                    let _ = send.send(Signal::Done(Err(e)));
                }
                Err(e)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cancellation_and_unknown_release_next_waiter_without_replay() {
        let lane = Arc::new(Lane::default());
        let req = Request::parse(1, &[b"BR.INCRBY", b"k", b"2"]).unwrap();
        let other = Request::parse(1, &[b"BR.INCRBY", b"other", b"1"]).unwrap();
        let (head, _) = lane.enqueue(&req);
        let leader = async {
            let Admission::Lead(batch) = lane.enter(&req).await else {
                panic!()
            };
            assert_eq!(batch.deltas().collect::<Vec<_>>(), [2]);
            drop(batch); // Simulate task cancellation during commit.
        };
        let follower = async {
            assert!(matches!(
                lane.enter(&req).await,
                Admission::Finished(Err(Error::Unknown))
            ));
        };
        let tail = async {
            let Admission::Lead(batch) = lane.enter(&other).await else {
                panic!()
            };
            assert_eq!(batch.deltas().count(), 0);
        };
        let release = async {
            let (cancelled, _) = lane.enqueue(&req);
            drop(cancelled);
            assert_eq!(lane.queue().waiting.len(), 3);
            drop(head);
        };
        tokio::join!(biased; leader, follower, tail, release);
        assert!(lane.queue().active.is_none());
    }
}
