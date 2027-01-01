//! Discovery is a bounded hint. Acquire all ResourceLimit locks in byte
//! order before any Run/Job, never in queue priority order. Keep ownership
//! checks and reservations in the transaction, not the discovery query.
use std::cmp::Reverse;
use std::collections::{BTreeSet, HashMap};

use super::*;

#[derive(Default)]
pub(super) struct Scans(std::sync::Mutex<HashMap<String, Resume>>);

#[derive(Clone)]
struct Resume {
    head: String,
    after: Candidate,
}

impl Scans {
    fn scope(req: &ClaimRequest) -> Result<String> {
        let mut types = req.accepted_job_types.clone().unwrap_or_default();
        types.sort_unstable();
        types.dedup();
        Ok(migrations::checksum(&serde_json::to_vec(&(
            &req.queue, types,
        ))?))
    }

    fn get(&self, scope: &str) -> Option<Resume> {
        self.0
            .lock()
            .expect("claim cursor poisoned")
            .get(scope)
            .cloned()
    }

    fn record(&self, scope: String, next: Option<Resume>) {
        let mut scans = self.0.lock().expect("claim cursor poisoned");
        if let Some(next) = next {
            if scans.len() >= 256 && !scans.contains_key(&scope) {
                scans.clear();
            }
            scans.insert(scope, next);
        } else {
            scans.remove(&scope);
        }
    }
}

struct Plan {
    rows: Vec<Candidate>,
    cursor: Option<(String, Option<Resume>)>,
}

#[derive(Clone, Deserialize)]
struct Candidate {
    id: String,
    run_id: Option<String>,
    concurrency_key: Option<String>,
    priority: i32,
    run_at: Time,
    #[serde(skip)]
    truncated: bool,
}

impl Candidate {
    fn rank(&self) -> (Reverse<i32>, Time, &str) {
        (Reverse(self.priority), self.run_at, &self.id)
    }
}

struct LimitState {
    limit: ResourceLimit,
    running: u64,
    picked: u64,
}

impl LimitState {
    fn blocked(&self, now: Time) -> bool {
        self.limit.blocked(now, self.running, self.picked)
    }
}

enum Stream<'a> {
    All,
    Key(Option<&'a str>),
    After(&'a Candidate),
}

impl Session<'_> {
    async fn candidates(
        &mut self,
        req: &ClaimRequest,
        now: Time,
        stream: Stream<'_>,
        size: usize,
    ) -> Result<Vec<Candidate>> {
        let mut args = vec![req.queue.clone().into(), now.into()];
        let collation = self.by_id();
        let mut sql = format!(
            "SELECT j.id,j.run_id,j.concurrency_key,j.priority,j.run_at FROM {} j
            WHERE j.queue=$1 AND j.status IN ('pending','retry_wait') AND j.run_at<=$2
            AND (j.expires_at IS NULL OR j.expires_at>$2)
            AND NOT EXISTS (SELECT 1 FROM {} p WHERE p.queue=j.queue AND p.job_type=j.job_type)
            AND (j.run_id IS NULL OR EXISTS (SELECT 1 FROM {} r WHERE r.id=j.run_id
                AND r.control_status='active' AND r.status IN ('pending','running')
                AND r.running_items<r.run_concurrency))",
            self.table("jobs"),
            self.table("queue_pauses"),
            self.table("runs")
        );
        match stream {
            Stream::All => {}
            Stream::After(previous) => {
                let priority = push(&mut args, i64::from(previous.priority));
                let at = push(&mut args, previous.run_at);
                let id = push(&mut args, previous.id.as_str());
                sql.push_str(&format!(
                    " AND (j.priority<{priority} OR (j.priority={priority}
                    AND (j.run_at>{at} OR (j.run_at={at} AND j.id{collation}>{id}))))"
                ));
            }
            Stream::Key(None) => sql.push_str(" AND j.concurrency_key IS NULL"),
            Stream::Key(Some(key)) => sql.push_str(&format!(
                " AND j.concurrency_key{collation}={}",
                push(&mut args, key)
            )),
        }
        if let Some(types) = &req.accepted_job_types {
            let params = types
                .iter()
                .map(|t| push(&mut args, t.as_str()))
                .collect::<Vec<_>>()
                .join(",");
            sql.push_str(&format!(" AND j.job_type IN ({params})"));
        }
        sql.push_str(&format!(
            " ORDER BY j.priority DESC,j.run_at,j.id{collation} LIMIT {}",
            push(&mut args, size as i64)
        ));
        self.query(sql, args).await
    }

    /// Seek over an entire waiting key via jobs_key_claim. DISTINCT and
    /// NOT IN on the priority stream would still walk every blocked row.
    async fn next_key(&mut self, queue: &str, after: Option<&str>) -> Result<Option<String>> {
        #[derive(Deserialize)]
        struct Key {
            concurrency_key: String,
        }
        let collation = self.by_id();
        let mut args = vec![queue.into()];
        let start = match after {
            Some(key) => format!(">{}", push(&mut args, key)),
            None => " IS NOT NULL".into(),
        };
        let sql = format!(
            "SELECT concurrency_key FROM {} WHERE queue=$1 AND status IN ('pending','retry_wait')
            AND concurrency_key{collation}{start} ORDER BY concurrency_key{collation} LIMIT 1",
            self.table("jobs")
        );
        Ok(self
            .query::<Key>(sql, args)
            .await?
            .pop()
            .map(|k| k.concurrency_key))
    }

    /// High-cardinality fallback: a partial set of stream heads cannot
    /// determine the winner. Each pass still reads the priority head and
    /// takes the gate lock. Only a single-key prefix proven blocked by the
    /// preceding pass is a valid seek hint, never an eligibility decision.
    async fn resume(
        &mut self,
        req: &ClaimRequest,
        now: Time,
        mut rows: Vec<Candidate>,
    ) -> Result<Plan> {
        let scope = Scans::scope(req)?;
        let head = rows[0].id.clone();
        let key = rows[0].concurrency_key.clone();
        let cursor = self.layout.scans.get(&scope);
        let front = rows.last_mut().expect("full prefix");
        front.truncated = true;
        let after = cursor
            .as_ref()
            .filter(|old| {
                old.head == head
                    && old.after.concurrency_key == key
                    && old.after.rank() > front.rank()
            })
            .map_or(&*front, |old| &old.after);
        let tail = self.candidates(req, now, Stream::After(after), 96).await?;
        let next = tail
            .last()
            .filter(|_| tail.iter().all(|row| row.concurrency_key == key))
            .map(|last| Resume {
                head,
                after: last.clone(),
            });
        rows.extend(tail);
        Ok(Plan {
            rows,
            cursor: Some((scope, next)),
        })
    }

    async fn discover(&mut self, req: &ClaimRequest, now: Time) -> Result<Plan> {
        let budget = req.candidate_budget();
        let size = budget / 2;
        let mut rows = self.candidates(req, now, Stream::All, size).await?;
        // In the common case the priority stream is already sufficient.
        // A homogeneous full prefix, however, can hide the entire queue.
        let Some(key) = rows.first().and_then(|row| row.concurrency_key.clone()) else {
            return Ok(Plan { rows, cursor: None });
        };
        if rows.len() < size
            || rows
                .iter()
                .any(|r| r.concurrency_key.as_ref() != Some(&key))
        {
            return Ok(Plan { rows, cursor: None });
        }

        // Discover bounded stream names before fetching any overflow heads.
        // Never return a lower-ranked overflow row if another stream could
        // precede it. The original prefix is always reconsidered from scratch.
        let remaining = budget - size;
        let mut streams = vec![None];
        let mut cursor = None;
        while let Some(next) = self.next_key(&req.queue, cursor.as_deref()).await? {
            cursor = Some(next.clone());
            if next != key {
                if streams.len() >= 24 {
                    return self.resume(req, now, rows).await;
                }
                streams.push(Some(next));
            }
        }
        let per_stream = req.limit.min(remaining / streams.len());
        rows.last_mut().expect("full prefix").truncated = true;
        for stream in streams {
            let mut slice = self
                .candidates(req, now, Stream::Key(stream.as_deref()), per_stream)
                .await?;
            if slice.len() == per_stream {
                slice.last_mut().expect("full stream").truncated = true;
            }
            rows.extend(slice);
        }
        rows.sort_unstable_by(|a, b| a.rank().cmp(&b.rank()));
        Ok(Plan { rows, cursor: None })
    }

    /// Acquire every absent-row guard before taking *any* resource row
    /// lock. Materialize the ordered input before invoking the volatile PG
    /// lock function; queue priority must never determine lock order.
    async fn guard_keys(&mut self, keys: &[&str]) -> Result<()> {
        if !self.layout.pg || keys.is_empty() {
            return Ok(());
        }
        let mut args = vec![self.table("resource_limits").into()];
        let values = keys
            .iter()
            .map(|key| format!("({})", push(&mut args, *key)))
            .collect::<Vec<_>>()
            .join(",");
        let sql = format!(
            r#"WITH ordered AS MATERIALIZED (
                SELECT k FROM (VALUES {values}) AS requested(k) ORDER BY k COLLATE "C"
            )
            SELECT pg_advisory_xact_lock_shared(hashtextextended(k,to_regclass($1)::oid::bigint))
            FROM ordered"#
        );
        self.execute(sql, args).await?;
        Ok(())
    }

    async fn resource_guards(&mut self, rows: &[Candidate]) -> Result<HashMap<String, LimitState>> {
        #[derive(Deserialize)]
        struct Count {
            resource_key: String,
            n: u64,
        }
        let keys: BTreeSet<_> = rows
            .iter()
            .filter_map(|row| row.concurrency_key.as_deref())
            .collect();
        let keys: Vec<_> = keys.into_iter().collect();
        self.guard_keys(&keys).await?;
        let mut limits = HashMap::new();
        let mut capped = Vec::new();
        // One parameter per key; keep SQLite below common variable limits.
        // Chunks remain contiguous in byte order, including on PostgreSQL.
        for chunk in keys.chunks(512) {
            let mut args = vec![];
            let params = placeholders(&mut args, chunk.iter().copied());
            let sql = format!(
                "SELECT * FROM {} WHERE resource_key IN ({params}) ORDER BY resource_key{}{}",
                self.table("resource_limits"),
                self.by_id(),
                self.lock(false)
            );
            for limit in self.query::<ResourceLimit>(sql, args).await? {
                if limit.max_concurrency.is_some() {
                    capped.push(limit.resource_key.clone());
                }
                limits.insert(
                    limit.resource_key.clone(),
                    LimitState {
                        limit,
                        running: 0,
                        picked: 0,
                    },
                );
            }
        }

        // A fresh statement after all locks sees preceding commits. Missing
        // GROUP BY rows mean zero running, not an unconfigured resource.
        for chunk in capped.chunks(512) {
            let mut args = vec![];
            let params = placeholders(&mut args, chunk.iter().map(String::as_str));
            let sql = format!(
                "SELECT concurrency_key AS resource_key,count(*) AS n FROM {}
                WHERE status='running' AND concurrency_key IN ({params}) GROUP BY concurrency_key",
                self.table("jobs")
            );
            for row in self.query::<Count>(sql, args).await? {
                limits
                    .get_mut(&row.resource_key)
                    .ok_or_else(|| state("unexpected resource count"))?
                    .running = row.n;
            }
        }
        Ok(limits)
    }

    async fn run_guards(&mut self, rows: &[Candidate]) -> Result<HashMap<String, Run>> {
        let ids: BTreeSet<_> = rows
            .iter()
            .filter_map(|row| row.run_id.as_deref())
            .collect();
        if ids.is_empty() {
            return Ok(HashMap::new());
        }
        let mut args = vec![];
        let vars = placeholders(&mut args, ids.into_iter());
        let sql = format!(
            "SELECT * FROM {} WHERE id IN ({vars}) ORDER BY id{}{}",
            self.table("runs"),
            self.by_id(),
            self.lock(true)
        );
        Ok(self
            .query::<Run>(sql, args)
            .await?
            .into_iter()
            .map(|r| (r.id.clone(), r))
            .collect())
    }

    pub(super) async fn take(&mut self, mut req: ClaimRequest) -> Result<Vec<ClaimedJob>> {
        req.validate()?;
        if req.accepted_job_types.as_ref().is_some_and(Vec::is_empty) {
            return Ok(vec![]);
        }
        req.limit = self.clamp_global_limit(&req.queue, req.limit).await?;
        if req.limit == 0 {
            return Ok(vec![]);
        }
        self.advisory("queue_pauses", &req.queue, true).await?;
        let pause = format!(
            "SELECT * FROM {} WHERE queue=$1 AND job_type IS NULL",
            self.table("queue_pauses")
        );
        if !self
            .query::<crate::QueuePause>(pause, vec![req.queue.clone().into()])
            .await?
            .is_empty()
        {
            return Ok(vec![]);
        }
        let cutoff = self.now().await?;
        let Plan {
            rows: candidates,
            cursor,
        } = self.discover(&req, cutoff).await?;
        debug_assert!(candidates.len() <= req.candidate_budget());
        if candidates.is_empty() {
            return Ok(vec![]);
        }
        let mut limits = self.resource_guards(&candidates).await?;
        let mut runs = self.run_guards(&candidates).await?;
        let mut changed = BTreeSet::new();
        let mut reserved = HashMap::<String, u64>::new();
        let mut selected = Vec::new();
        let now = self.now().await?;
        let sql = format!(
            "SELECT * FROM {} WHERE id=$1{}",
            self.table("jobs"),
            self.lock(true)
        );
        let mut frontier: Option<Option<String>> = None;
        for row in candidates {
            // A truncated stream can have a better unseen candidate. Only
            // advance past it when its entire key is still blocked, including
            // reservations made earlier in this same batch.
            if let Some(key) = frontier
                && key
                    .as_ref()
                    .and_then(|k| limits.get(k))
                    .is_none_or(|gate| !gate.blocked(now))
            {
                break;
            }
            frontier = row.truncated.then(|| row.concurrency_key.clone());
            let resource = row
                .concurrency_key
                .as_ref()
                .and_then(|key| limits.get_mut(key));
            if resource.as_ref().is_some_and(|gate| gate.blocked(now)) {
                continue;
            }
            if let Some(id) = &row.run_id
                && runs.get(id).is_none_or(|r| {
                    r.status.terminal()
                        || r.control_status != RunControlStatus::Active
                        || r.running_items + reserved.get(id).copied().unwrap_or_default()
                            >= r.run_concurrency as u64
                })
            {
                continue;
            }
            let Some(job) = self
                .query::<Job>(sql.clone(), vec![row.id.into()])
                .await?
                .pop()
            else {
                continue;
            };
            // Queue/type/membership are immutable; the pause lock covers
            // both scopes. A racing transition can still revoke eligibility.
            if job.concurrency_key != row.concurrency_key || job.run_id != row.run_id {
                return Err(state("job membership changed"));
            }
            if !job.status.waiting()
                || job.run_at > now
                || job.expired(now)
                || job.priority.0 != row.priority
                || job.run_at != row.run_at
            {
                continue;
            }
            if let Some(id) = &job.run_id {
                *reserved.entry(id.clone()).or_default() += 1;
            }
            if let Some(gate) = resource {
                gate.picked += 1;
            }
            selected.push(job);
            if selected.len() == req.limit {
                break;
            }
        }
        // Finalize against one fresh clock with all selected rows locked.
        // No Attempt or slot is persisted until every cutoff has validated.
        let now = self.now().await?;
        let mut out = Vec::with_capacity(selected.len());
        let mut pacing = HashMap::new();
        for job in selected {
            if job.expired(now) || job.run_at > now {
                continue;
            }
            if let Some(key) = job.concurrency_key.as_ref()
                && let Some(gate) = limits.get(key)
            {
                if gate.limit.blocked(now, gate.running, 0) {
                    continue;
                }
                if let Some(ms) = gate.limit.min_interval_ms.filter(|ms| *ms > 0) {
                    pacing.insert(key.clone(), add_ms(now, ms as i64)?);
                }
            }
            if let Some(id) = &job.run_id {
                changed.insert(id.clone());
                runs.get_mut(id).expect("locked Run").record_transition(
                    job.status,
                    JobStatus::Running,
                    now,
                );
            }
            out.push(job.reserve(&req, now)?);
        }
        if let Some((scope, next)) = cursor {
            let proven = next.filter(|hint| {
                out.is_empty()
                    && hint
                        .after
                        .concurrency_key
                        .as_ref()
                        .and_then(|key| limits.get(key))
                        .is_some_and(|gate| gate.blocked(now))
            });
            self.layout.scans.record(scope, proven);
        }
        for claim in &out {
            self.update(&claim.job).await?;
            self.insert(std::slice::from_ref(&claim.attempt), false)
                .await?;
        }
        for id in changed {
            self.update(&runs[&id]).await?;
        }
        for (key, until) in pacing {
            self.execute(
                format!(
                    "UPDATE {} SET next_allowed_at=$1,updated_at=$2 WHERE resource_key=$3",
                    self.table("resource_limits")
                ),
                vec![until.into(), now.into(), key.into()],
            )
            .await?;
        }
        Ok(out)
    }
}
