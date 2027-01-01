use super::*;

impl Session<'_> {
    async fn submit(
        &mut self,
        req: SubmitRunRequest,
        parent: Option<(String, RerunKind)>,
        reason: Option<String>,
    ) -> Result<Run> {
        req.validate()?;
        if let Some(policy) = &req.on_finish {
            self.check_dispatch_input(&policy.payload_json).await?;
        }
        let now = self.now().await?;
        let (parent_run_id, rerun_kind) = parent.unzip();
        let run = Run {
            terminal_generation: 0,
            id: new_id(),
            task_type: req.task_type,
            queue: req.queue,
            status: RunStatus::Pending,
            control_status: RunControlStatus::Active,
            parent_run_id,
            rerun_kind,
            rerun_reason: reason,
            run_concurrency: req.run_concurrency,
            total_items: req.items.len() as u64,
            running_items: 0,
            completed_items: 0,
            failed_items: 0,
            cancelled_items: 0,
            metadata_json: req.metadata_json,
            created_at: now,
            started_at: None,
            finished_at: None,
            updated_at: now,
        };
        let jobs = req
            .items
            .into_iter()
            .map(|i| {
                let request = EnqueueRequest {
                    queue: run.queue.clone(),
                    job_type: run.task_type.clone(),
                    item_key: i.item_key,
                    dedup_key: i.dedup_key,
                    concurrency_key: i.concurrency_key,
                    cache_key: i.cache_key,
                    trace_parent: i.trace_parent,
                    execution_timeout_ms: i.execution_timeout_ms,
                    expires_at: i.expires_at,
                    payload_json: i.payload_json,
                    priority: i.priority.unwrap_or_default(),
                    max_attempts: req.max_attempts.unwrap_or(3),
                    ..Default::default()
                }
                .normalized()?;
                let job = Job::pending(request, Some(run.id.clone()), now);
                job.validate_start(now, run.parent_run_id.is_some())?;
                Ok(job)
            })
            .collect::<Result<Vec<_>>>()?;
        self.insert(std::slice::from_ref(&run), false).await?;
        if let Some(policy) = req.on_finish {
            self.execute(
                format!(
                    "UPDATE {} SET on_finish_json=$1 WHERE id=$2",
                    self.table("runs")
                ),
                vec![
                    serde_json::to_string(&policy)?.into(),
                    run.id.as_str().into(),
                ],
            )
            .await?;
        }
        self.insert(&jobs, false).await?;
        self.wake().await?;
        Ok(run)
    }

    async fn copy_run(&mut self, id: &str, kind: RerunKind, reason: Option<String>) -> Result<Run> {
        let source: Run = self.one(id, true).await?;
        let condition = if kind == RerunKind::Failed {
            " AND status='dead'"
        } else {
            ""
        };
        let sql = format!(
            "SELECT * FROM {} WHERE run_id=$1{condition} ORDER BY id{}",
            self.table("jobs"),
            self.by_id()
        );
        let jobs = self.query::<Job>(sql, vec![id.into()]).await?;
        let budget = jobs.first().map(|j| j.max_attempts);
        let items = jobs
            .into_iter()
            .map(|j| SubmitRunItem {
                execution_timeout_ms: j.execution_timeout_ms,
                expires_at: j.expires_at,
                item_key: j.item_key,
                dedup_key: j.dedup_key,
                concurrency_key: j.concurrency_key,
                priority: Some(j.priority),
                payload_json: j.payload_json,
                trace_parent: j.trace_parent,
                cache_key: j.cache_key,
            })
            .collect();
        self.submit(
            SubmitRunRequest {
                on_finish: None,
                task_type: source.task_type,
                queue: source.queue,
                run_concurrency: source.run_concurrency,
                items,
                metadata_json: source.metadata_json,
                max_attempts: budget,
            },
            Some((source.id, kind)),
            reason,
        )
        .await
    }

    async fn control(&mut self, id: &str, target: RunControlStatus) -> Result<Run> {
        let mut run: Run = self.one(id, true).await?;
        if run.status.terminal()
            || run.control_status == target
            || run.control_status == RunControlStatus::Cancelled
        {
            return Err(state("invalid run transition"));
        }
        let now = self.now().await?;
        run.updated_at = now;
        run.control_status = target;
        match target {
            RunControlStatus::Cancelled => {
                // All transitions lock this parent first. Cancel in two
                // set-wise updates; no scan of unrelated jobs, no payload reads.
                let jobs = self.table("jobs");
                let attempts = self.table("attempts");
                let count=self.execute(format!("UPDATE {jobs} SET status='cancelled',
                  fencing_token=CASE WHEN fencing_token=9223372036854775807 THEN fencing_token ELSE fencing_token+1 END,
                  active_attempt_id=NULL,locked_by=NULL,locked_until=NULL,finished_at=$1,updated_at=$1
                  WHERE run_id=$2 AND status IN ('pending','retry_wait','running')"),
                  vec![now.into(),id.into()]).await?;
                let n = self
                    .execute(
                        format!(
                            "UPDATE {attempts} SET status='lost',finished_at=$1
                  WHERE status='running' AND job_id IN (SELECT id FROM {jobs} WHERE run_id=$2)"
                        ),
                        vec![now.into(), id.into()],
                    )
                    .await?;
                if n != run.running_items {
                    return Err(state("inconsistent run ownership"));
                }
                run.cancelled_items += count;
                if run.completed_items + run.cancelled_items + run.failed_items != run.total_items {
                    return Err(state("run count mismatch"));
                }
                run.running_items = 0;
                run.finished_at = Some(now);
                run.status = RunStatus::Cancelled;
                self.seal_terminal(&mut run).await?;
                self.wake().await?;
            }
            RunControlStatus::Active => self.wake().await?,
            RunControlStatus::Paused => {}
        }
        self.update(&run).await?;
        Ok(run)
    }
}

#[async_trait]
impl<D: Database> RunStore for SqlBackend<D> {
    async fn submit_run(&self, req: SubmitRunRequest) -> Result<Run> {
        atomic!(self, s, s.submit(req, None, None).await)
    }
    async fn pause_run(&self, id: &str) -> Result<Run> {
        atomic!(self, s, s.control(id, RunControlStatus::Paused).await)
    }
    async fn resume_run(&self, id: &str) -> Result<Run> {
        atomic!(self, s, s.control(id, RunControlStatus::Active).await)
    }
    async fn cancel_run(&self, id: &str) -> Result<Run> {
        atomic!(self, s, s.control(id, RunControlStatus::Cancelled).await)
    }
    async fn clone_run(&self, id: &str, reason: Option<String>) -> Result<Run> {
        atomic!(self, s, s.copy_run(id, RerunKind::Clone, reason).await)
    }
    async fn rerun_failed(&self, id: &str, reason: Option<String>) -> Result<Run> {
        atomic!(self, s, s.copy_run(id, RerunKind::Failed, reason).await)
    }
}
