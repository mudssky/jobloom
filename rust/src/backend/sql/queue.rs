use super::*;
use std::collections::{HashMap, HashSet};

#[derive(Deserialize)]
struct Candidate {
    id: String,
    run_id: Option<String>,
    concurrency_key: Option<String>,
    priority: i32,
    run_at: Time,
}

#[derive(Deserialize)]
struct CountRow {
    n: u64,
}

struct LimitState {
    limit: ResourceLimit,
    running: u32,
    picked: u32,
    next_at: Option<Time>,
}

#[derive(Deserialize)]
struct Parent {
    run_id: Option<String>,
}

enum Exit {
    Done(Option<Value>),
    Failed(Option<String>, String, Option<Time>),
    Lost,
    Cancel,
}

impl Session<'_> {
    pub(super) async fn admit(&mut self, req: EnqueueRequest) -> Result<EnqueueOutcome> {
        let job = Job::pending(req.normalized()?, None, self.now().await?);
        let jobs = self.table("jobs");
        // The unique indexes arbitrate races. DO NOTHING also leaves a
        // caller-owned PG transaction usable after a duplicate admission.
        for _ in 0..4 {
            if self.insert(std::slice::from_ref(&job), true).await? == 1 {
                self.wake().await?;
                return Ok(EnqueueOutcome {
                    job,
                    deduplicated: false,
                    priority_bumped: false,
                });
            }
            if let Some(receipt) = &job.submission_id {
                let sql = format!("SELECT * FROM {jobs} WHERE queue=$1 AND submission_id=$2");
                if let Some(found) = self
                    .query::<Job>(sql, vec![job.queue.clone().into(), receipt.clone().into()])
                    .await?
                    .pop()
                {
                    return Ok(EnqueueOutcome {
                        job: found,
                        deduplicated: true,
                        priority_bumped: false,
                    });
                }
                return Err(JobLoomError::AlreadyExists(
                    "different active receipt".into(),
                ));
            }
            let Some(key) = &job.dedup_key else {
                return Err(JobLoomError::AlreadyExists("job ID".into()));
            };
            let sql = format!(
                "SELECT * FROM {jobs} WHERE queue=$1 AND dedup_key=$2
                AND status IN ('pending','retry_wait','running'){}",
                self.lock(false)
            );
            if let Some(mut found) = self
                .query::<Job>(sql, vec![job.queue.clone().into(), key.clone().into()])
                .await?
                .pop()
            {
                let bump = found.status.waiting() && job.priority > found.priority;
                if bump {
                    found.priority = job.priority;
                    if found.status == JobStatus::Pending {
                        found.run_at = found.run_at.min(job.run_at);
                    }
                    found.updated_at = self.now().await?;
                    self.execute(
                        format!(
                            "UPDATE {jobs} SET priority=$1,run_at=$2,updated_at=$3 WHERE id=$4"
                        ),
                        vec![
                            i64::from(found.priority.0).into(),
                            found.run_at.into(),
                            found.updated_at.into(),
                            found.id.clone().into(),
                        ],
                    )
                    .await?;
                    self.wake().await?;
                }
                return Ok(EnqueueOutcome {
                    job: found,
                    deduplicated: true,
                    priority_bumped: bump,
                });
            }
            // The conflicting row left the active index between statements.
        }
        Err(JobLoomError::AlreadyExists("contended active key".into()))
    }

    async fn admit_batch(&mut self, requests: Vec<EnqueueRequest>) -> Result<Vec<Job>> {
        if requests.is_empty() {
            return Err(invalid("empty batch"));
        }
        let now = self.now().await?;
        let jobs = requests
            .into_iter()
            .map(|r| Ok(Job::pending(r.normalized()?, None, now)))
            .collect::<Result<Vec<_>>>()?;
        self.insert(&jobs, false).await?;
        self.wake().await?;
        Ok(jobs)
    }

    async fn candidates(
        &mut self,
        req: &ClaimRequest,
        now: Time,
        blocked_keys: &[String],
        after: Option<&Candidate>,
    ) -> Result<Vec<Candidate>> {
        let mut args = vec![req.queue.clone().into(), now.into()];
        let mut sql = format!(
            "SELECT j.id,j.run_id,j.concurrency_key,j.priority,j.run_at FROM {} j
            WHERE j.queue=$1 AND j.status IN ('pending','retry_wait') AND j.run_at<=$2
            AND (j.run_id IS NULL OR EXISTS (SELECT 1 FROM {} r WHERE r.id=j.run_id
                AND r.control_status='active' AND r.running_items<r.run_concurrency))",
            self.table("jobs"),
            self.table("runs")
        );
        if let Some(types) = &req.accepted_job_types {
            let params = types
                .iter()
                .map(|t| push(&mut args, t.as_str()))
                .collect::<Vec<_>>()
                .join(",");
            sql.push_str(&format!(" AND j.job_type IN ({params})"));
        }
        if !blocked_keys.is_empty() {
            let params = blocked_keys
                .iter()
                .map(|k| push(&mut args, k.as_str()))
                .collect::<Vec<_>>()
                .join(",");
            sql.push_str(&format!(
                " AND (j.concurrency_key IS NULL OR j.concurrency_key NOT IN ({params}))"
            ));
        }
        let collation = self.by_id();
        if let Some(prev) = after {
            let pri = push(&mut args, i64::from(prev.priority));
            let at = push(&mut args, prev.run_at);
            let id = push(&mut args, prev.id.as_str());
            sql.push_str(&format!(
                " AND (j.priority<{pri} OR (j.priority={pri}
                AND (j.run_at>{at} OR (j.run_at={at} AND j.id{collation}>{id}))))"
            ));
        }
        sql.push_str(&format!(
            " ORDER BY j.priority DESC,j.run_at,j.id{collation} LIMIT 64"
        ));
        self.query(sql, args).await
    }

    // Discovery takes no locks. Lock the parent first, then its job, always
    // skipping contended rows on distributed claim. Membership is
    // immutable. Recheck every mutable admission condition after locking.
    async fn locked_pair(
        &mut self,
        id: &str,
        run_id: Option<&str>,
        skip: bool,
    ) -> Result<Option<(Job, Option<Run>)>> {
        let lock = self.lock(skip);
        let parent = if let Some(rid) = run_id {
            let sql = format!("SELECT * FROM {} WHERE id=$1{lock}", self.table("runs"));
            let Some(run) = self.query::<Run>(sql, vec![rid.into()]).await?.pop() else {
                return Ok(None);
            };
            Some(run)
        } else {
            None
        };
        let sql = format!("SELECT * FROM {} WHERE id=$1{lock}", self.table("jobs"));
        let Some(job) = self.query::<Job>(sql, vec![id.into()]).await?.pop() else {
            return Ok(None);
        };
        if job.run_id.as_deref() != run_id {
            return Err(state("job membership changed"));
        }
        Ok(Some((job, parent)))
    }

    async fn pair(&mut self, id: &str) -> Result<(Job, Option<Run>)> {
        let sql = format!("SELECT run_id FROM {} WHERE id=$1", self.table("jobs"));
        let parent = self
            .query::<Parent>(sql, vec![id.into()])
            .await?
            .pop()
            .ok_or_else(|| missing(id))?;
        self.locked_pair(id, parent.run_id.as_deref(), false)
            .await?
            .ok_or_else(|| missing(id))
    }

    async fn persist(
        &mut self,
        job: &Job,
        run: Option<Run>,
        old: JobStatus,
        owner: Option<&JobLease>,
    ) -> Result<()> {
        self.update_if(job, owner).await?;
        if let Some(mut r) = run {
            r.record_transition(old, job.status, job.updated_at);
            self.update(&r).await?;
        }
        Ok(())
    }

    async fn take(&mut self, mut req: ClaimRequest) -> Result<Vec<ClaimedJob>> {
        req.validate()?;
        if req.accepted_job_types.as_ref().is_some_and(Vec::is_empty) {
            return Ok(vec![]);
        }
        let capped = self.clamp_global_limit(&req.queue, req.limit).await?;
        if capped == 0 {
            return Ok(vec![]);
        }
        req.limit = capped;
        // Discover and lock the entire selected set first in ResourceLimit ->
        // Run -> Job -> Attempt order. Even a maximum token at the end of the
        // page must reject the claim before any Attempt, budget or Run slot is written.
        let mut selected = Vec::new();
        let mut parents = HashMap::<String, (Run, u64)>::new();
        let mut limits = HashMap::<String, Option<LimitState>>::new();
        let mut blocked_keys = Vec::<String>::new();
        let mut blocked_set = HashSet::<String>::new();
        let mut after = None;
        let cutoff = self.now().await?;
        while selected.len() < req.limit {
            let list = self
                .candidates(&req, cutoff, &blocked_keys, after.as_ref())
                .await?;
            let more = list.len() == 64;
            for row in list {
                after = Some(row);
                let candidate = after.as_ref().expect("candidate");
                if let Some(ck) = candidate.concurrency_key.as_deref()
                    && blocked_set.contains(ck)
                {
                    continue;
                }
                if candidate
                    .run_id
                    .as_ref()
                    .and_then(|id| parents.get(id))
                    .is_some_and(|(_, available)| *available == 0)
                {
                    continue;
                }
                if let Some(ck) = candidate.concurrency_key.as_deref() {
                    if !limits.contains_key(ck) {
                        let sql = format!(
                            "SELECT * FROM {} WHERE resource_key=$1{}",
                            self.table("resource_limits"),
                            self.lock(false)
                        );
                        let entry = match self
                            .query::<ResourceLimit>(sql, vec![ck.into()])
                            .await?
                            .pop()
                        {
                            Some(rl) => {
                                let running = if rl.max_concurrency.is_some() {
                                    let count_sql = format!(
                                        "SELECT count(*) AS n FROM {} WHERE concurrency_key=$1 AND status='running'",
                                        self.table("jobs")
                                    );
                                    self.query::<CountRow>(count_sql, vec![ck.into()])
                                        .await?
                                        .pop()
                                        .map_or(0, |r| r.n as u32)
                                } else {
                                    0
                                };
                                Some(LimitState {
                                    limit: rl,
                                    running,
                                    picked: 0,
                                    next_at: None,
                                })
                            }
                            None => None,
                        };
                        limits.insert(ck.to_owned(), entry);
                    }
                    if let Some(Some(ls)) = limits.get(ck) {
                        if let Some(max) = ls.limit.max_concurrency
                            && ls.running.saturating_add(ls.picked) >= max
                        {
                            if blocked_set.insert(ck.to_owned()) && blocked_keys.len() < 64 {
                                blocked_keys.push(ck.to_owned());
                            }
                            continue;
                        }
                        if ls.limit.min_interval_ms.is_some() {
                            let gate = ls.next_at.or(ls.limit.next_allowed_at);
                            if gate.is_some_and(|t| t > cutoff) {
                                let check_now = self.now().await?;
                                if gate.is_some_and(|t| t > check_now) {
                                    if blocked_set.insert(ck.to_owned()) && blocked_keys.len() < 64
                                    {
                                        blocked_keys.push(ck.to_owned());
                                    }
                                    continue;
                                }
                            }
                        }
                    }
                }
                let Some((j, run)) = self
                    .locked_pair(&candidate.id, candidate.run_id.as_deref(), true)
                    .await?
                else {
                    continue;
                };
                if j.concurrency_key.as_deref() != candidate.concurrency_key.as_deref() {
                    return Err(state("job concurrency_key changed"));
                }
                if !j.status.waiting()
                    || j.run_at > cutoff
                    || run.as_ref().is_some_and(|r| {
                        r.control_status != RunControlStatus::Active
                            || r.running_items >= r.run_concurrency as u64
                    })
                {
                    continue;
                }
                if j.run_at > self.now().await? {
                    continue;
                }
                if j.fencing_token == i64::MAX {
                    return Err(state("fencing token exhausted"));
                }
                if let Some(run) = run {
                    let free = run.run_concurrency as u64 - run.running_items;
                    parents.entry(run.id.clone()).or_insert((run, free)).1 -= 1;
                }
                if let Some(ck) = j.concurrency_key.as_deref()
                    && let Some(Some(ls)) = limits.get_mut(ck)
                {
                    ls.picked += 1;
                    if let Some(ms) = ls.limit.min_interval_ms {
                        ls.next_at = Some(add_ms(cutoff, ms as i64)?);
                        if ms > 0 && blocked_set.insert(ck.to_owned()) && blocked_keys.len() < 64 {
                            blocked_keys.push(ck.to_owned());
                        }
                    }
                    if let Some(max) = ls.limit.max_concurrency
                        && ls.running.saturating_add(ls.picked) >= max
                        && blocked_set.insert(ck.to_owned())
                        && blocked_keys.len() < 64
                    {
                        blocked_keys.push(ck.to_owned());
                    }
                }
                selected.push(j);
                if selected.len() == req.limit {
                    break;
                }
            }
            if !more {
                break;
            }
        }
        if selected.is_empty() {
            return Ok(Vec::new());
        }
        let now = self.now().await?;
        let until = deadline(now, req.lease_duration_ms)?;
        let mut out = Vec::with_capacity(selected.len());
        let mut key_next = HashMap::<String, Time>::new();
        for mut j in selected {
            if j.run_at > now {
                return Err(state("authority clock moved before claim eligibility"));
            }
            if let Some(id) = &j.run_id {
                parents
                    .get_mut(id)
                    .expect("locked Run")
                    .0
                    .record_transition(j.status, JobStatus::Running, now);
            }
            if let Some(ck) = j.concurrency_key.as_deref()
                && let Some(Some(ls)) = limits.get(ck)
                && let Some(ms) = ls.limit.min_interval_ms
            {
                key_next.insert(ck.to_owned(), add_ms(now, ms as i64)?);
            }
            j.status = JobStatus::Running;
            j.attempts += 1;
            j.fencing_token += 1;
            j.phase = None;
            j.active_attempt_id = Some(new_id());
            j.locked_by = Some(req.worker_id.clone());
            j.locked_until = Some(until);
            j.started_at.get_or_insert(now);
            j.updated_at = now;
            let attempt = Attempt {
                id: j.active_attempt_id.clone().expect("claimed attempt"),
                job_id: j.id.clone(),
                attempt_no: j.fencing_token,
                fencing_token: j.fencing_token,
                worker_id: req.worker_id.clone(),
                status: AttemptStatus::Running,
                phase: None,
                error_code: None,
                error_message: None,
                result_json: None,
                started_at: now,
                finished_at: None,
            };
            self.update(&j).await?;
            self.insert(std::slice::from_ref(&attempt), false).await?;
            out.push(ClaimedJob { job: j, attempt });
        }
        for (run, _) in parents.into_values() {
            self.update(&run).await?;
        }
        let rl_table = self.table("resource_limits");
        for (ck, next_at) in key_next {
            self.execute(
                format!(
                    "UPDATE {rl_table} SET next_allowed_at=$1,updated_at=$2 WHERE resource_key=$3"
                ),
                vec![next_at.into(), now.into(), ck.into()],
            )
            .await?;
        }
        Ok(out)
    }

    async fn beat(&mut self, lease: &JobLease, ms: i64, phase: Option<String>) -> Result<()> {
        let (j, _) = self.pair(&lease.job_id).await?;
        let now = self.now().await?;
        j.check_lease(lease, now)?;
        let until = j.locked_until.expect("owned").max(deadline(now, ms)?);
        let phase = optional(phase);
        let clock = if self.layout.pg {
            "clock_timestamp()"
        } else {
            "$2"
        };
        let sql=format!("UPDATE {} SET locked_until=$1,updated_at=$2,phase=coalesce($3,phase)
            WHERE id=$4 AND active_attempt_id=$5 AND fencing_token=$6 AND status='running' AND locked_until>{clock}",
            self.table("jobs"));
        let n = self
            .execute(
                sql,
                vec![
                    until.into(),
                    now.into(),
                    Arg::Text(phase.clone()),
                    j.id.into(),
                    lease.attempt_id.clone().into(),
                    lease.fencing_token.into(),
                ],
            )
            .await?;
        if n != 1 {
            return Err(stale(&lease.job_id));
        }
        if let Some(phase) = phase {
            self.execute(
                format!("UPDATE {} SET phase=$1 WHERE id=$2", self.table("attempts")),
                vec![phase.into(), lease.attempt_id.clone().into()],
            )
            .await?;
        }
        Ok(())
    }

    async fn end(
        &mut self,
        mut j: Job,
        run: Option<Run>,
        lease: Option<&JobLease>,
        why: Exit,
    ) -> Result<Job> {
        let now = self.now().await?;
        if let Some(proof) = lease {
            j.check_lease(proof, now)?;
        }
        let old = j.status;
        let mut attempt = if let Some(id) = &j.active_attempt_id {
            Some(self.one::<Attempt>(id, true).await?)
        } else {
            None
        };
        match why {
            Exit::Done(result) => {
                j.status = JobStatus::Completed;
                if let Some(a) = &mut attempt {
                    a.status = AttemptStatus::Completed;
                    a.result_json = result.clone();
                }
                j.result_json = result;
            }
            Exit::Cancel => {
                if !old.active() {
                    return Err(state("job not cancellable"));
                }
                j.fencing_token = j.fencing_token.saturating_add(1);
                j.status = JobStatus::Cancelled;
                if let Some(a) = &mut attempt {
                    a.status = AttemptStatus::Lost;
                }
            }
            exit => {
                let (code, message, retry_at, lost) = match exit {
                    Exit::Failed(code, message, at) => {
                        if message.is_empty() {
                            return Err(invalid("empty error message"));
                        }
                        (optional(code), message, at.map(instant).transpose()?, false)
                    }
                    Exit::Lost => (
                        Some("lease_expired".into()),
                        "worker lease expired".to_owned(),
                        Some(now),
                        true,
                    ),
                    _ => unreachable!(),
                };
                if let Some(at) = retry_at.filter(|_| j.attempts < j.max_attempts) {
                    j.status = JobStatus::RetryWait;
                    j.run_at = at;
                } else {
                    j.status = JobStatus::Dead;
                }
                if let Some(a) = &mut attempt {
                    a.status = if lost {
                        AttemptStatus::Lost
                    } else if j.status.waiting() {
                        AttemptStatus::Retry
                    } else {
                        AttemptStatus::Failed
                    };
                    a.error_code = code.clone();
                    a.error_message = Some(message.clone());
                }
                j.last_error_code = code;
                j.last_error_message = Some(message);
            }
        }
        j.clear_owner();
        j.finished_at = (!j.status.waiting()).then_some(now);
        j.updated_at = now;
        self.persist(&j, run, old, lease).await?;
        if let Some(mut a) = attempt {
            a.finished_at = Some(now);
            self.update(&a).await?;
        }
        if j.status.waiting() {
            self.wake().await?;
        }
        Ok(j)
    }

    async fn finish_job(&mut self, lease: &JobLease, exit: Exit) -> Result<Job> {
        let (job, run) = self.pair(&lease.job_id).await?;
        self.end(job, run, Some(lease), exit).await
    }

    async fn rescue(&mut self) -> Result<Vec<String>> {
        #[derive(Deserialize)]
        struct Expired {
            id: String,
            run_id: Option<String>,
        }
        let now = self.now().await?;
        let sql = format!(
            "SELECT id,run_id FROM {} WHERE status='running' AND locked_until<=$1 ORDER BY locked_until LIMIT 256",
            self.table("jobs")
        );
        let mut rows = self.query::<Expired>(sql, vec![now.into()]).await?;
        // A rejected heartbeat can briefly hold an expired row lock. Skipping
        // it would make this rescue pass report a false negative. Serialize
        // rechecks in a deterministic parent/child order, with a bounded wait.
        if self.layout.pg && !rows.is_empty() {
            self.execute("SET LOCAL lock_timeout = '2s'".into(), vec![])
                .await?;
            rows.sort_unstable_by(|a, b| (&a.run_id, &a.id).cmp(&(&b.run_id, &b.id)));
        }
        let mut out = Vec::new();
        for row in rows {
            if let Some((job, run)) = self
                .locked_pair(&row.id, row.run_id.as_deref(), false)
                .await?
                && job.status == JobStatus::Running
                && job.locked_until.is_some_and(|t| t <= now)
            {
                self.end(job, run, None, Exit::Lost).await?;
                out.push(row.id);
            }
        }
        Ok(out)
    }

    async fn replay(&mut self, id: &str) -> Result<Job> {
        let (mut job, run) = self.pair(id).await?;
        if job.status != JobStatus::Dead
            || run
                .as_ref()
                .is_some_and(|r| r.control_status == RunControlStatus::Cancelled)
        {
            return Err(state("job not replayable"));
        }
        job.status = JobStatus::Pending;
        job.attempts = 0;
        job.run_at = self.now().await?;
        job.updated_at = job.run_at;
        job.finished_at = None;
        job.phase = None;
        job.last_error_code = None;
        job.last_error_message = None;
        self.persist(&job, run, JobStatus::Dead, None).await?;
        self.wake().await?;
        Ok(job)
    }
}

#[async_trait]
impl<D: Database> QueueStore for SqlBackend<D> {
    async fn enqueue(&self, req: EnqueueRequest) -> Result<EnqueueOutcome> {
        atomic!(self, s, s.admit(req).await)
    }
    async fn enqueue_batch(&self, items: Vec<EnqueueRequest>) -> Result<Vec<Job>> {
        atomic!(self, s, s.admit_batch(items).await)
    }
    async fn claim(&self, req: ClaimRequest) -> Result<Vec<ClaimedJob>> {
        atomic!(self, s, s.take(req).await)
    }
    async fn heartbeat(&self, lease: &JobLease, ms: i64, phase: Option<String>) -> Result<()> {
        atomic!(self, s, s.beat(lease, ms, phase).await)
    }
    async fn complete(&self, lease: &JobLease, result: Option<Value>) -> Result<Job> {
        atomic!(self, s, s.finish_job(lease, Exit::Done(result)).await)
    }
    async fn fail_or_retry(
        &self,
        lease: &JobLease,
        code: Option<String>,
        message: String,
        at: Option<Time>,
    ) -> Result<Job> {
        atomic!(
            self,
            s,
            s.finish_job(lease, Exit::Failed(code, message, at)).await
        )
    }
    async fn rescue_expired_leases(&self) -> Result<Vec<String>> {
        atomic!(self, s, s.rescue().await)
    }
    async fn cancel_job(&self, id: &str) -> Result<Job> {
        atomic!(
            self,
            s,
            async {
                let (job, run) = s.pair(id).await?;
                s.end(job, run, None, Exit::Cancel).await
            }
            .await
        )
    }
    async fn retry_dead_job(&self, id: &str) -> Result<Job> {
        atomic!(self, s, s.replay(id).await)
    }
}
