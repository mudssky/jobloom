//! Lazy priority merge. A closed resource hides its entire stream for this
//! call, but a paused Run or type hides only that group within the resource.
//! Reopening a gate reconsiders the original head without a stale cursor.
use std::collections::{BTreeSet, HashMap, btree_set};
use std::iter::Peekable;
use std::ops::Bound::{Excluded, Unbounded};

use super::{Instant, Job, MemoryState, OrderKey};

type Group = (String, Option<String>);

#[derive(Default)]
struct Stream {
    heads: BTreeSet<OrderKey>,
    groups: HashMap<Group, BTreeSet<OrderKey>>,
}

#[derive(Default)]
pub(super) struct Waiting {
    delayed: BTreeSet<(Instant, String)>,
    heads: BTreeSet<OrderKey>,
    streams: HashMap<Option<String>, Stream>,
}

impl Waiting {
    pub fn insert(&mut self, job: &Job) {
        if job.run_at > job.updated_at {
            self.delayed.insert((job.run_at, job.id.clone()));
        } else {
            self.ready(job);
        }
    }

    fn ready(&mut self, job: &Job) {
        let stream = self.streams.entry(job.concurrency_key.clone()).or_default();
        if let Some(head) = stream.heads.first() {
            self.heads.remove(head);
        }
        let group = stream
            .groups
            .entry((job.job_type.clone(), job.run_id.clone()))
            .or_default();
        if let Some(head) = group.first() {
            stream.heads.remove(head);
        }
        group.insert(job.order());
        stream
            .heads
            .insert(group.first().expect("inserted").clone());
        self.heads
            .insert(stream.heads.first().expect("inserted").clone());
    }

    pub fn remove(&mut self, job: &Job) {
        if self.delayed.remove(&(job.run_at, job.id.clone())) {
            return;
        }
        let stream = self
            .streams
            .get_mut(&job.concurrency_key)
            .expect("waiting stream");
        let bucket = (job.job_type.clone(), job.run_id.clone());
        let group = stream.groups.get_mut(&bucket).expect("waiting group");
        let order = job.order();
        self.heads.remove(&order);
        stream.heads.remove(&order);
        group.remove(&order);
        if let Some(head) = group.first() {
            stream.heads.insert(head.clone());
        } else {
            stream.groups.remove(&bucket);
        }
        if let Some(head) = stream.heads.first() {
            self.heads.insert(head.clone());
        } else {
            self.streams.remove(&job.concurrency_key);
        }
    }

    pub fn empty(&self) -> bool {
        self.heads.is_empty() && self.delayed.is_empty()
    }

    /// Promotion has a separate bound. Don't pick a lower priority when
    /// an unpromoted due Job could still win the queue.
    pub fn promote(&mut self, jobs: &HashMap<String, Job>, now: Instant, budget: usize) -> bool {
        for _ in 0..budget {
            let Some((at, id)) = self.delayed.first() else {
                return true;
            };
            if *at > now {
                return true;
            }
            let job = &jobs[id];
            self.delayed.pop_first();
            self.ready(job);
        }
        self.delayed.first().is_none_or(|(at, _)| *at > now)
    }

    pub fn candidates<'a>(
        &'a self,
        state: &'a MemoryState,
        budget: usize,
        mut visit: impl FnMut(&'a Job) -> Visit,
    ) {
        let mut outer = Merge::new(&self.heads);
        let mut streams = HashMap::new();
        for _ in 0..budget {
            let Some(key) = outer.pop() else { break };
            let job = &state.jobs[&key.2];
            let advance = match visit(job) {
                Visit::Done => break,
                Visit::Blocked => continue,
                Visit::SkipGroup => false,
                Visit::More => true,
            };
            let stream = &self.streams[&job.concurrency_key];
            let inner = streams
                .entry(job.concurrency_key.as_deref())
                .or_insert_with(|| {
                    let mut inner = Merge::new(&stream.heads);
                    inner.pop(); // this head was taken from the outer merge
                    inner
                });
            if advance {
                let group = &stream.groups[&(job.job_type.clone(), job.run_id.clone())];
                if let Some(next) = group.range((Excluded(key), Unbounded)).next() {
                    inner.tails.insert(next);
                }
            }
            if let Some(next) = inner.pop() {
                outer.tails.insert(next);
            }
        }
    }
}

// Untouched streams stay in their original index. Only streams that
// actually competed in this claim contribute an additional tail entry.
struct Merge<'a> {
    heads: Peekable<btree_set::Iter<'a, OrderKey>>,
    tails: BTreeSet<&'a OrderKey>,
}

impl<'a> Merge<'a> {
    fn new(heads: &'a BTreeSet<OrderKey>) -> Self {
        Self {
            heads: heads.iter().peekable(),
            tails: BTreeSet::new(),
        }
    }

    fn pop(&mut self) -> Option<&'a OrderKey> {
        match (self.heads.peek(), self.tails.first()) {
            (Some(head), Some(tail)) if head < tail => self.heads.next(),
            (_, Some(_)) => self.tails.pop_first(),
            _ => self.heads.next(),
        }
    }
}

pub(super) enum Visit {
    Done,
    Blocked,
    SkipGroup,
    More,
}
