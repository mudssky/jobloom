//! A runtime owns one cursor, not one cursor per queue, worker or backend.
//! Never hold the cursor mutex during storage or user code.
use std::future::Future;
use std::sync::Mutex;

use crate::{CancellationToken, ClaimRequest, ClaimedJob, JobLoom, Result, invalid};
use serde::{Deserialize, Serialize};

/// Policy for the first queue probed by a free local worker slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueStrategy {
    Strict,
    RoundRobin,
    Weighted,
}

/// A fixed ordered list of queues and, only for Weighted, their ticket counts.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueuePolicy {
    pub strategy: QueueStrategy,
    pub queues: Vec<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "weights"
    )]
    pub weights: Option<Vec<u8>>,
}

fn weights<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<Vec<u8>>, D::Error> {
    Vec::deserialize(d).map(Some)
}

impl QueuePolicy {
    /// Validate all names, limits and strategy-specific fields before startup.
    pub fn validate(&self) -> Result<()> {
        if !(1..=64).contains(&self.queues.len())
            || self.queues.iter().enumerate().any(|(i, q)| {
                q.trim().is_empty()
                    || q.chars().any(char::is_control)
                    || self.queues[..i].contains(q)
            })
        {
            return Err(invalid("expected 1..=64 distinct nonblank queues"));
        }
        match (self.strategy, &self.weights) {
            (QueueStrategy::Weighted, Some(weights))
                if weights.len() == self.queues.len()
                    && weights.iter().all(|n| (1..=64).contains(n)) =>
            {
                Ok(())
            }
            (QueueStrategy::RoundRobin | QueueStrategy::Strict, None) => Ok(()),
            _ => Err(invalid(
                "weights required only for weighted queues, each 1..=64",
            )),
        }
    }
}

#[derive(Default)]
struct Cursor {
    ticket: usize,
    generation: u64,
}

/// Share this immutable selection plan across all free slots. The cursor
/// is local to this instance; named [JobLoom::run_once] calls bypass it.
pub struct QueueSelector {
    queues: Vec<String>,
    ends: Vec<usize>,
    rotating: bool,
    skip_holes: bool,
    cursor: Mutex<Cursor>,
}

impl QueueSelector {
    /// Validate and compile cumulative ranges, never expanding individual tickets.
    pub fn new(policy: QueuePolicy) -> Result<Self> {
        policy.validate()?;
        let rotating = policy.strategy != QueueStrategy::Strict;
        let mut end = 0;
        let ends = (0..policy.queues.len())
            .map(|i| {
                end += policy.weights.as_ref().map_or(1, |w| usize::from(w[i]));
                end
            })
            .collect();
        Ok(Self {
            queues: policy.queues,
            ends,
            rotating,
            skip_holes: rotating,
            cursor: Mutex::default(),
        })
    }

    pub(super) fn legacy(queues: Vec<String>) -> Result<Self> {
        let mut plan = Self::new(QueuePolicy {
            strategy: QueueStrategy::RoundRobin,
            queues,
            weights: None,
        })?;
        plan.skip_holes = false;
        Ok(plan)
    }

    /// Registered queue names, without repetition for weights.
    pub fn queues(&self) -> &[String] {
        &self.queues
    }

    fn reserve(&self) -> Result<(usize, u64)> {
        if !self.rotating {
            return Ok((0, 0));
        }
        let mut cursor = self.cursor.lock().expect("queue cursor poisoned");
        let index = self.ends.partition_point(|end| *end <= cursor.ticket);
        cursor.generation = cursor
            .generation
            .checked_add(1)
            .ok_or_else(|| invalid("queue turn exhausted"))?;
        cursor.ticket = (cursor.ticket + 1) % self.ends[self.ends.len() - 1];
        Ok((index, cursor.generation))
    }

    fn advanced(&self, winner: usize, serial: u64) {
        let mut cursor = self.cursor.lock().expect("queue cursor poisoned");
        if cursor.generation == serial {
            let first = if winner == 0 {
                0
            } else {
                self.ends[winner - 1]
            };
            cursor.ticket = (first + 1) % self.ends[self.ends.len() - 1];
        }
    }

    /// Probe at most once per distinct queue with limit 1. The host supplies
    /// a normal guarded storage claim, not a peek. Errors and stop prevent
    /// further probes; a late fallback cannot overwrite a newer reservation.
    pub async fn claim_with<F, Fut>(
        &self,
        req: ClaimRequest,
        stop: &CancellationToken,
        claim: F,
    ) -> Result<Option<ClaimedJob>>
    where
        F: FnMut(ClaimRequest) -> Fut,
        Fut: Future<Output = Result<Vec<ClaimedJob>>>,
    {
        self.probe(req, || !stop.is_cancelled(), claim)
            .await
            .map(|(_, owner)| owner)
    }

    pub(super) async fn probe<F, Fut>(
        &self,
        mut req: ClaimRequest,
        admit: impl Fn() -> bool,
        mut claim: F,
    ) -> Result<(usize, Option<ClaimedJob>)>
    where
        F: FnMut(ClaimRequest) -> Fut,
        Fut: Future<Output = Result<Vec<ClaimedJob>>>,
    {
        req.validate()?;
        if !admit() {
            return Ok((0, None));
        }
        let (start, serial) = self.reserve()?;
        req.limit = 1;
        for offset in 0..self.queues.len() {
            if !admit() {
                break;
            }
            let index = (start + offset) % self.queues.len();
            req.queue.clone_from(&self.queues[index]);
            if let Some(owner) = claim(req.clone()).await?.pop() {
                if offset > 0 && self.skip_holes {
                    self.advanced(index, serial);
                }
                return Ok((start, Some(owner)));
            }
        }
        Ok((start, None))
    }
}

impl JobLoom {
    /// One free-slot pass using a shared selector, never a producer route.
    pub async fn run_next(
        &self,
        selector: &QueueSelector,
        stop: &CancellationToken,
    ) -> Result<usize> {
        let req = self.claim_request(&selector.queues[0], 1)?;
        let Some(owner) = selector
            .claim_with(req, stop, |req| self.backend.claim(req))
            .await?
        else {
            return Ok(0);
        };
        self.execute(owner).await?;
        Ok(1)
    }
}
