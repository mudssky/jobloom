use super::*;
use crate::backend::transition::Failure;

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
    async fn receipt(&mut self, job: &Job) -> Result<Option<EnqueueOutcome>> {
        let Some(receipt) = job.submission_id.as_deref() else {
            return Ok(None);
        };
        let sql = format!(
            "SELECT * FROM {} WHERE queue=$1 AND submission_id=$2",
            self.table("jobs")
        );
        Ok(self
            .query::<Job>(sql, vec![job.queue.as_str().into(), receipt.into()])
            .await?
            .pop()
            .map(|job| EnqueueOutcome {
                job,
                deduplicated: true,
                priority_bumped: false,
            }))
    }

    pub(super) async fn admit(&mut self, req: EnqueueRequest) -> Result<EnqueueOutcome> {
        let job = Job::pending(req.normalized()?, None, self.now().await?);
        let jobs = self.table("jobs");
        // A receipt is an existing intent: a retry can arrive after the
        // original expiry. Reject an invalid new admission before inserting
        // anything (also in a caller-owned transaction).
        if let Err(error) = job.validate_start(job.created_at, false) {
            return self.receipt(&job).await?.ok_or(error);
        }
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
            if job.submission_id.is_some() {
                return self
                    .receipt(&job)
                    .await?
                    .ok_or_else(|| JobLoomError::AlreadyExists("different active receipt".into()));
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
                let now = self.now().await?;
                let bump =
                    !found.expired(now) && found.status.waiting() && job.priority > found.priority;
                if bump {
                    found.priority = job.priority;
                    if found.status == JobStatus::Pending {
                        found.run_at = found.run_at.min(job.run_at);
                    }
                    found.updated_at = now;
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
            .map(|r| {
                let job = Job::pending(r.normalized()?, None, now);
                job.validate_start(now, false)?;
                Ok(job)
            })
            .collect::<Result<Vec<_>>>()?;
        self.insert(&jobs, false).await?;
        self.wake().await?;
        Ok(jobs)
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
            let was_terminal = r.status.terminal();
            r.record_transition(old, job.status, job.updated_at);
            if !was_terminal && r.status.terminal() {
                self.seal_terminal(&mut r).await?;
            }
            self.update(&r).await?;
        }
        Ok(())
    }

    async fn beat(&mut self, lease: &JobLease, ms: i64, phase: Option<String>) -> Result<()> {
        let (mut j, _) = self.pair(&lease.job_id).await?;
        j.check_lease(lease, self.now().await?)?;
        let attempt = self.one::<Attempt>(&lease.attempt_id, true).await?;
        let now = self.now().await?;
        j.check_lease(lease, now)?;
        j.renew(&attempt, now, ms)?;
        let until = j.locked_until.expect("owned");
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
        let now = self.now().await?;
        if let Some(proof) = lease {
            j.check_lease(proof, now)?;
        }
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
                let failure = match exit {
                    Exit::Failed(code, message, at) => {
                        if message.is_empty() {
                            return Err(invalid("empty error message"));
                        }
                        Failure::Reported(optional(code), message, at.map(instant).transpose()?)
                    }
                    Exit::Lost => Failure::Lost,
                    _ => unreachable!(),
                };
                j.fail(
                    attempt
                        .as_mut()
                        .ok_or_else(|| state("missing active attempt"))?,
                    now,
                    failure,
                );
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
        if j.status.waiting() || j.status == JobStatus::Cancelled {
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
                && let Some(until) = job.locked_until
                && until <= now
                && until <= self.now().await?
            {
                self.end(job, run, None, Exit::Lost).await?;
                out.push(row.id);
            }
        }
        Ok(out)
    }

    pub(super) async fn cancel_by_key(
        &mut self,
        queue: &str,
        key: &str,
        id: &str,
        token: i64,
    ) -> Result<Job> {
        let owner = self
            .job_by_key(queue, key)
            .await?
            .ok_or_else(|| missing("dedup binding"))?;
        if owner.id != id || owner.fencing_token != token {
            return Err(state("dedup binding changed"));
        }
        // Lock the originally observed parent/Job only. Rechecking the
        // active unique predicate under that lock cannot target a replacement.
        let pair = self.locked_pair(id, owner.run_id.as_deref(), false).await?;
        if let Some((job, run)) = pair
            && job.status.active()
            && job.queue == queue
            && job.dedup_key.as_deref() == Some(key)
            && job.fencing_token == token
        {
            return self.end(job, run, None, Exit::Cancel).await;
        }
        if self.job_by_key(queue, key).await?.is_none() {
            return Err(missing("dedup binding"));
        }
        Err(state("dedup binding changed"))
    }

    pub(super) async fn expire(&mut self, limit: usize) -> Result<usize> {
        #[derive(Deserialize)]
        struct Due {
            id: String,
            run_id: Option<String>,
        }
        let now = self.now().await?;
        let sql = format!(
            "SELECT id,run_id FROM {} WHERE expires_at IS NOT NULL AND expires_at<=$1
             AND status IN ('pending','retry_wait') ORDER BY expires_at,id{} LIMIT $2",
            self.table("jobs"),
            self.by_id()
        );
        let rows = self
            .query::<Due>(sql, vec![now.into(), (limit as i64).into()])
            .await?;
        let mut count = 0;
        for row in rows {
            if let Some((mut job, run)) = self
                .locked_pair(&row.id, row.run_id.as_deref(), true)
                .await?
            {
                let at = self.now().await?;
                if !job.status.waiting() || !job.expired(at) || job.active_attempt_id.is_some() {
                    continue;
                }
                let old = job.status;
                job.expire(at);
                self.persist(&job, run, old, None).await?;
                count += 1;
            }
        }
        if count > 0 {
            self.wake().await?;
        }
        Ok(count)
    }

    pub(super) async fn replay(&mut self, id: &str, expected: Option<i64>) -> Result<Job> {
        let (mut job, run) = self.pair(id).await?;
        if run.as_ref().is_some_and(|r| {
            r.control_status == RunControlStatus::Cancelled || r.terminal_generation == i64::MAX
        }) {
            return Err(state("cancelled Run"));
        }
        job.reopen(expected, self.now().await?)?;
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
        atomic!(self, s, s.replay(id, None).await)
    }
}
