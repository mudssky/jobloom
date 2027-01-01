//! Discovery is a bounded hint. Acquire all ResourceLimit locks in byte
//! order before any Run/Job, never in queue priority order. Keep ownership
//! checks and reservations in the transaction, not the discovery query.
use std::cmp::Reverse;
use std::collections::{BTreeSet, HashMap};

use super::*;

const MAX_PREFIX_KEYS: usize = 16;
const MAX_STREAMS: usize = 24;

#[derive(Deserialize)]
struct Candidate {
    id: String,
    run_id: Option<String>,
    concurrency_key: Option<String>,
    priority: i32,
    run_at: Time,
}

struct Plan {
    rows: Vec<Candidate>,
    prefix: usize,
    excluded: Vec<String>,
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
    Excluding(&'a BTreeSet<String>),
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
            Stream::Excluding(keys) => {
                let vars = placeholders(&mut args, keys.iter().map(String::as_str));
                sql.push_str(&format!(
                    " AND (j.concurrency_key IS NULL OR j.concurrency_key{collation} NOT IN ({vars}))"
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
        let rows = self.query(sql, args).await?;
        #[cfg(test)]
        super::claim_tests::candidate_page(rows.len());
        Ok(rows)
    }

    /// Seek over an entire waiting key via jobs_key_claim. DISTINCT and
    /// NOT IN on the priority stream would still walk every blocked row.
    async fn next_key(&mut self, queue: &str, after: Option<&str>) -> Result<Option<String>> {
        #[derive(Deserialize)]
        struct Key {
            concurrency_key: String,
        }
        #[cfg(test)]
        super::claim_tests::key_lookup();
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

    /// Return a small set of keys only when the whole window is keyed.
    /// A diverse, ordinary backlog stays on the single-query fast path.
    fn prefix_keys(rows: &[Candidate]) -> Option<BTreeSet<String>> {
        let mut keys = BTreeSet::new();
        for row in rows {
            keys.insert(row.concurrency_key.as_deref()?);
            if keys.len() > MAX_PREFIX_KEYS {
                return None;
            }
        }
        Some(keys.into_iter().map(str::to_owned).collect())
    }

    /// Merge one head per remaining stream only if the catalogue fits.
    /// Otherwise collect at most two heads in live priority order: beyond
    /// a long A the first can be another blocked key B, still hiding C.
    async fn other_heads(
        &mut self,
        req: &ClaimRequest,
        now: Time,
        mut excluded: BTreeSet<String>,
    ) -> Result<Vec<Candidate>> {
        let mut streams = vec![None];
        let mut cursor = None;
        for _ in 0..MAX_STREAMS {
            let Some(next) = self.next_key(&req.queue, cursor.as_deref()).await? else {
                let mut heads = Vec::new();
                for stream in streams {
                    heads.extend(
                        self.candidates(req, now, Stream::Key(stream.as_deref()), 1)
                            .await?,
                    );
                }
                heads.sort_unstable_by(|a, b| a.rank().cmp(&b.rank()));
                return Ok(heads);
            };
            cursor = Some(next.clone());
            if !excluded.contains(&next) {
                streams.push(Some(next));
            }
        }
        let mut heads = self
            .candidates(req, now, Stream::Excluding(&excluded), 1)
            .await?;
        if let Some(key) = heads.first().and_then(|row| row.concurrency_key.as_ref()) {
            excluded.insert(key.clone());
            heads.extend(
                self.candidates(req, now, Stream::Excluding(&excluded), 1)
                    .await?,
            );
        }
        Ok(heads)
    }

    /// No cursor survives the call. A prior first ID tells us nothing
    /// about newly eligible, resumed or inserted rows further down.
    async fn discover(&mut self, req: &ClaimRequest, now: Time) -> Result<Plan> {
        let size = req.candidate_budget() / 2;
        let rows = self.candidates(req, now, Stream::All, size).await?;
        let mut plan = Plan {
            prefix: rows.len(),
            rows,
            excluded: Vec::new(),
        };
        if plan.prefix < size {
            return Ok(plan);
        }
        let Some(prefix) = Self::prefix_keys(&plan.rows) else {
            return Ok(plan);
        };
        // Planning only: avoid collecting extra streams when the prefix
        // has an open gate. Ordered resource locks still govern admission.
        #[derive(Deserialize)]
        struct Count {
            n: usize,
        }
        let mut args = Vec::new();
        let sql = self.closed_count(prefix.iter().map(String::as_str), &mut args);
        let hint = self
            .query::<Count>(sql, args)
            .await?
            .pop()
            .ok_or_else(|| state("missing gate count"))?;
        if hint.n == prefix.len() {
            plan.excluded.extend(prefix.iter().cloned());
            plan.rows.extend(self.other_heads(req, now, prefix).await?);
        }
        Ok(plan)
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

    /// A cap is closed only while its actual running count is high
    /// enough. A configured row or a previously observed deadline is not
    /// a proof. Indexed probes also see earlier starts in this transaction.
    fn closed_count<'a>(&self, keys: impl Iterator<Item = &'a str>, args: &mut Vec<Arg>) -> String {
        let params = placeholders(args, keys);
        let now = if self.layout.pg {
            "clock_timestamp()".into()
        } else {
            push(args, millis(Utc::now()))
        };
        format!(
            "SELECT count(*) AS n FROM {} l WHERE l.resource_key IN ({params})
             AND (l.cooldown_until>{now} OR (l.min_interval_ms>0 AND l.next_allowed_at>{now})
             OR (l.max_concurrency IS NOT NULL AND l.max_concurrency<=
                 (SELECT count(*) FROM {} j WHERE j.status='running' AND j.concurrency_key=l.resource_key)))",
            self.table("resource_limits"),self.table("jobs")
        )
    }

    /// Existing resource locks serialize new starts, not completion of
    /// holders. Recheck every crossed gate in the reservation UPDATE's
    /// snapshot, not in a separate SELECT that could already be stale.
    async fn assign(&mut self, job: &Job, crossed: &[String]) -> Result<bool> {
        let (mut sql, mut args) = self.update_query(job, false)?;
        let now = if self.layout.pg {
            "clock_timestamp()".into()
        } else {
            push(&mut args, millis(Utc::now()))
        };
        sql.push_str(&format!(" AND (expires_at IS NULL OR expires_at>{now})"));
        if !crossed.is_empty() {
            let proof = self.closed_count(crossed.iter().map(String::as_str), &mut args);
            let expected = push(&mut args, crossed.len() as i64);
            sql.push_str(&format!(" AND ({proof})={expected}"));
            #[cfg(all(test, feature = "postgres"))]
            super::claim_tests::before_final_gate_check().await;
        }
        Ok(self.execute(sql, args).await? == 1)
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
            prefix,
            mut excluded,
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
        let mut alternate = false;
        for (index, row) in candidates.into_iter().enumerate() {
            // Only one head is known per alternate stream. If the first
            // open head turns out stale or locked, an unseen successor may
            // outrank every other stream. Yield instead of guessing.
            if alternate {
                break;
            }
            let head = index >= prefix;
            if index == prefix
                && (!selected.is_empty()
                    || excluded
                        .iter()
                        .any(|k| limits.get(k).is_none_or(|gate| !gate.blocked(now))))
            {
                break;
            }
            let resource = row
                .concurrency_key
                .as_ref()
                .and_then(|key| limits.get_mut(key));
            if let Some(gate) = resource.as_ref()
                && gate.blocked(now)
            {
                if head {
                    excluded.push(gate.limit.resource_key.clone());
                }
                continue;
            }
            alternate = head;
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
        if selected.is_empty() {
            return Ok(vec![]);
        }
        let now = self.now().await?;
        let mut out = Vec::with_capacity(selected.len());
        let crossed = if alternate { excluded.as_slice() } else { &[] };
        for job in selected {
            if job.expired(now) || job.run_at > now {
                continue;
            }
            let gate = job.concurrency_key.as_ref().and_then(|key| limits.get(key));
            if gate.is_some_and(|g| g.limit.blocked(now, g.running, 0)) {
                continue;
            }
            let old = job.status;
            let claim = job.reserve(&req, now)?;
            if !self.assign(&claim.job, crossed).await? {
                // No attempt, pacing advance or Run counter has been spent.
                // Do not fall through to lower priorities on a reopened gate.
                break;
            }
            self.insert(std::slice::from_ref(&claim.attempt), false)
                .await?;
            if let Some(id) = &claim.job.run_id {
                changed.insert(id.clone());
                runs.get_mut(id).expect("locked Run").record_transition(
                    old,
                    JobStatus::Running,
                    now,
                );
            }
            if let Some(gate) = gate
                && let Some(ms) = gate.limit.min_interval_ms.filter(|ms| *ms > 0)
            {
                // Already locked in the resource phase.
                let until = add_ms(now, ms as i64)?;
                self.execute(
                    format!(
                        "UPDATE {} SET next_allowed_at=$1,updated_at=$2 WHERE resource_key=$3",
                        self.table("resource_limits")
                    ),
                    vec![
                        until.into(),
                        now.into(),
                        gate.limit.resource_key.as_str().into(),
                    ],
                )
                .await?;
            }
            out.push(claim);
        }
        for id in changed {
            self.update(&runs[&id]).await?;
        }
        Ok(out)
    }
}
