//! The schedule row serializes occurrence CAS, re-entry and finish. Lease
//! generations are retained across release to rule out same-holder ABA.
use super::*;

#[derive(Deserialize)]
struct Found {
    #[serde(rename = "id")]
    _id: String,
}

impl Session<'_> {
    async fn register(&mut self, def: ScheduleDef, initial: Option<Time>) -> Result<ScheduleState> {
        def.validate()?;
        let initial = initial.map(instant).transpose()?;
        let new = ScheduleState {
            def,
            revision: 1,
            enabled: true,
            paused: false,
            running_run_id: None,
            next_run_at: initial,
            last_run_at: None,
            last_status: None,
            last_duration_ms: None,
            last_summary: None,
            last_error: None,
            consecutive_failures: 0,
            updated_at: self.now().await?,
        };
        if self.insert(std::slice::from_ref(&new), true).await? == 1 {
            return Ok(new);
        }
        let mut stored: ScheduleState = self.one(&new.def.id, true).await?;
        if stored.def != new.def {
            stored.revision = stored
                .revision
                .checked_add(1)
                .ok_or_else(|| state("schedule revision limit"))?;
            stored.def = new.def;
            stored.next_run_at = initial;
            stored.updated_at = self.now().await?;
            self.update(&stored).await?;
        }
        Ok(stored)
    }

    async fn pause(&mut self, id: &str, paused: bool) -> Result<ScheduleState> {
        let mut row: ScheduleState = self.one(id, true).await?;
        row.paused = paused;
        row.updated_at = self.now().await?;
        self.update(&row).await?;
        Ok(row)
    }

    async fn fire(&mut self, req: ScheduleClaim) -> Result<ScheduleRun> {
        if req.instance_id.is_empty() {
            return Err(invalid("missing instance ID"));
        }
        let mut s: ScheduleState = self.one(&req.schedule_id, true).await?;
        if !s.enabled {
            return Err(state("schedule disabled"));
        }
        let runs = self.table("schedule_runs");
        let automatic = req.trigger_source == TriggerSource::Schedule;
        let leader = if automatic && s.def.mode == ScheduleMode::Leader {
            Some(
                self.guard("scheduler")
                    .await?
                    .ok_or_else(|| stale(&s.def.id))?,
            )
        } else {
            None
        };
        if automatic {
            let due = req
                .scheduled_for
                .map(instant)
                .transpose()?
                .ok_or_else(|| invalid("missing due time"))?;
            if s.paused || req.expected_revision != Some(s.revision) || s.next_run_at != Some(due) {
                return Err(state("stale or paused schedule"));
            }
            let sql = format!(
                "SELECT id FROM {runs} WHERE schedule_id=$1 AND trigger_source='schedule' AND scheduled_for>=$2 LIMIT 1"
            );
            if !self
                .query::<Found>(sql, vec![s.def.id.clone().into(), due.into()])
                .await?
                .is_empty()
            {
                return Err(state("occurrence already consumed"));
            }
        } else if req.scheduled_for.is_some() {
            return Err(invalid("manual dispatch cannot own a tick"));
        }
        if !s.def.allow_concurrent {
            let sql =
                format!("SELECT id FROM {runs} WHERE schedule_id=$1 AND status='running' LIMIT 1");
            if !self
                .query::<Found>(sql, vec![s.def.id.clone().into()])
                .await?
                .is_empty()
            {
                return Err(JobLoomError::ScheduleAlreadyRunning(s.def.id));
            }
        }
        let now = self.now().await?;
        if let Some(proof) = leader
            && (proof.holder_id != req.instance_id
                || Some(proof.generation) != req.generation
                || proof.expires_at <= now)
        {
            return Err(stale(&s.def.id));
        }
        if automatic {
            let next = req
                .next_run_at
                .map(instant)
                .transpose()?
                .ok_or_else(|| invalid("missing next time"))?;
            if s.next_run_at.is_none_or(|t| t > now) || next <= now {
                return Err(state("schedule not due or cursor not advanced"));
            }
            s.next_run_at = Some(next);
        }
        let run = ScheduleRun {
            id: new_id(),
            schedule_id: req.schedule_id,
            trigger_source: req.trigger_source,
            instance_id: req.instance_id,
            status: ScheduleRunStatus::Running,
            scheduled_for: req.scheduled_for.map(millis),
            summary: None,
            error_message: None,
            started_at: now,
            finished_at: None,
            duration_ms: None,
            locked_until: Some(deadline(now, req.lease_duration_ms)?),
        };
        if !s.def.allow_concurrent {
            s.running_run_id = Some(run.id.clone());
        }
        s.updated_at = now;
        self.insert(std::slice::from_ref(&run), false).await?;
        self.update(&s).await?;
        Ok(run)
    }

    async fn live(&mut self, lease: &ScheduleLease) -> Result<(ScheduleState, ScheduleRun, Time)> {
        let parent: ScheduleState = self.one(&lease.schedule_id, true).await?;
        let run: ScheduleRun = self.one(&lease.run_id, true).await?;
        let now = self.now().await?;
        if run.schedule_id != lease.schedule_id
            || run.instance_id != lease.instance_id
            || run.status != ScheduleRunStatus::Running
            || run.locked_until.is_none_or(|until| until <= now)
        {
            return Err(stale(&lease.run_id));
        }
        Ok((parent, run, now))
    }

    async fn extend(&mut self, lease: &ScheduleLease, ms: i64) -> Result<()> {
        let (_, mut run, now) = self.live(lease).await?;
        run.locked_until = run.locked_until.max(Some(deadline(now, ms)?));
        self.update(&run).await
    }

    async fn finish(
        &mut self,
        owned: (ScheduleState, ScheduleRun, Time),
        status: ScheduleRunStatus,
        summary: Option<String>,
        message: Option<String>,
    ) -> Result<ScheduleRun> {
        if status == ScheduleRunStatus::Running {
            return Err(invalid("expected terminal status"));
        }
        let (mut s, mut run, now) = owned;
        run.status = status;
        run.locked_until = None;
        run.duration_ms = Some((now - run.started_at).num_milliseconds().max(0));
        run.finished_at = Some(now);
        run.summary = optional(summary);
        run.error_message = optional(message);
        if s.running_run_id.as_ref() == Some(&run.id) {
            s.running_run_id = None;
        }
        s.last_run_at = Some(now);
        s.last_status = Some(status);
        s.last_duration_ms = run.duration_ms;
        s.last_summary.clone_from(&run.summary);
        s.last_error.clone_from(&run.error_message);
        s.updated_at = now;
        if status == ScheduleRunStatus::Failed {
            s.consecutive_failures = (s.consecutive_failures + 1).min(i32::MAX as u32);
        } else if status == ScheduleRunStatus::Completed {
            s.consecutive_failures = 0;
        }
        self.update(&run).await?;
        self.update(&s).await?;
        Ok(run)
    }

    async fn recover_schedules(&mut self) -> Result<Vec<String>> {
        #[derive(Deserialize)]
        struct Lost {
            id: String,
            schedule_id: String,
        }
        let now = self.now().await?;
        let sql = format!(
            "SELECT id,schedule_id FROM {} WHERE status='running' AND locked_until<=$1 ORDER BY locked_until LIMIT 256",
            self.table("schedule_runs")
        );
        let lost = self.query::<Lost>(sql, vec![now.into()]).await?;
        let mut expired = Vec::new();
        for candidate in lost {
            let sql = format!(
                "SELECT * FROM {} WHERE id=$1{}",
                self.table("schedules"),
                self.lock(true)
            );
            let Some(s) = self
                .query::<ScheduleState>(sql, vec![candidate.schedule_id.into()])
                .await?
                .pop()
            else {
                continue;
            };
            let run: ScheduleRun = self.one(&candidate.id, true).await?;
            if run.status == ScheduleRunStatus::Running
                && run.locked_until.is_some_and(|v| v <= now)
            {
                self.finish(
                    (s, run, now),
                    ScheduleRunStatus::Failed,
                    None,
                    Some("lease_expired".into()),
                )
                .await?;
                expired.push(candidate.id);
            }
        }
        Ok(expired)
    }

    pub(super) async fn guard(&mut self, name: &str) -> Result<Option<LeaderGuard>> {
        let sql = format!(
            "SELECT * FROM {} WHERE lock_name=$1{}",
            self.table("leader_leases"),
            self.lock(false)
        );
        Ok(self
            .query::<LeaderGuard>(sql, vec![name.into()])
            .await?
            .pop())
    }

    async fn acquire(&mut self, name: &str, holder: &str, ttl: i64) -> Result<Option<LeaderGuard>> {
        if name.is_empty() || holder.is_empty() {
            return Err(invalid("missing lock name or owner"));
        }
        if name == "maintenance" {
            self.advisory("leader_leases", name, false).await?;
        }
        let table = self.table("leader_leases");
        let now = self.now().await?;
        let until = deadline(now, ttl)?;
        let insert = format!(
            "INSERT INTO {table} (lock_name,holder_id,generation,expires_at,updated_at)
            VALUES ($1,$2,1,$3,$4) ON CONFLICT(lock_name) DO NOTHING"
        );
        if self
            .execute(
                insert,
                vec![name.into(), holder.into(), until.into(), now.into()],
            )
            .await?
            == 1
        {
            return Ok(Some(LeaderGuard {
                lock_name: name.into(),
                holder_id: holder.into(),
                generation: 1,
                expires_at: until,
            }));
        }
        let mut g = self.guard(name).await?.ok_or_else(|| missing(name))?;
        let now = self.now().await?;
        if g.expires_at > now {
            return Ok(None);
        }
        g.generation = g
            .generation
            .checked_add(1)
            .ok_or_else(|| state("leader generation exhausted"))?;
        g.holder_id = holder.into();
        g.expires_at = deadline(now, ttl)?;
        self.write_guard(&g, now).await?;
        Ok(Some(g))
    }

    async fn write_guard(&mut self, g: &LeaderGuard, now: Time) -> Result<()> {
        let sql = format!(
            "UPDATE {} SET holder_id=$1,generation=$2,expires_at=$3,updated_at=$4 WHERE lock_name=$5",
            self.table("leader_leases")
        );
        self.execute(
            sql,
            vec![
                g.holder_id.clone().into(),
                g.generation.into(),
                g.expires_at.into(),
                now.into(),
                g.lock_name.clone().into(),
            ],
        )
        .await?;
        Ok(())
    }

    async fn change_guard(
        &mut self,
        expected: &LeaderGuard,
        ttl: Option<i64>,
    ) -> Result<Option<LeaderGuard>> {
        if expected.lock_name == "maintenance" {
            self.advisory("leader_leases", &expected.lock_name, false)
                .await?;
        }
        let Some(mut g) = self.guard(&expected.lock_name).await? else {
            return Ok(None);
        };
        let now = self.now().await?;
        if g.holder_id != expected.holder_id
            || g.generation != expected.generation
            || g.expires_at <= now
        {
            return Ok(None);
        }
        g.expires_at = if let Some(ms) = ttl {
            deadline(now, ms)?
        } else {
            now
        };
        self.write_guard(&g, now).await?;
        Ok(Some(g))
    }
}

#[async_trait]
impl<D: Database> ScheduleStore for SqlBackend<D> {
    async fn upsert_schedule(
        &self,
        def: ScheduleDef,
        initial: Option<Time>,
    ) -> Result<ScheduleState> {
        atomic!(self, s, s.register(def, initial).await)
    }
    async fn pause_schedule(&self, id: &str) -> Result<ScheduleState> {
        atomic!(self, s, s.pause(id, true).await)
    }
    async fn resume_schedule(&self, id: &str) -> Result<ScheduleState> {
        atomic!(self, s, s.pause(id, false).await)
    }
    async fn claim_schedule_run(&self, req: ScheduleClaim) -> Result<ScheduleRun> {
        atomic!(self, s, s.fire(req).await)
    }
    async fn heartbeat_schedule_run(&self, lease: &ScheduleLease, ms: i64) -> Result<()> {
        atomic!(self, s, s.extend(lease, ms).await)
    }
    async fn finish_schedule_run(
        &self,
        lease: &ScheduleLease,
        status: ScheduleRunStatus,
        summary: Option<String>,
        error: Option<String>,
    ) -> Result<ScheduleRun> {
        atomic!(
            self,
            s,
            async {
                let owned = s.live(lease).await?;
                s.finish(owned, status, summary, error).await
            }
            .await
        )
    }
    async fn rescue_schedule_leases(&self) -> Result<Vec<String>> {
        atomic!(self, s, s.recover_schedules().await)
    }
}

#[async_trait]
impl<D: Database> LeaderLock for SqlBackend<D> {
    async fn try_acquire(&self, name: &str, holder: &str, ttl: i64) -> Result<Option<LeaderGuard>> {
        atomic!(self, s, s.acquire(name, holder, ttl).await)
    }
    async fn renew(&self, g: &LeaderGuard, ttl: i64) -> Result<Option<LeaderGuard>> {
        atomic!(self, s, s.change_guard(g, Some(ttl)).await)
    }
    async fn release(&self, g: &LeaderGuard) -> Result<bool> {
        atomic!(self, s, s.change_guard(g, None).await.map(|v| v.is_some()))
    }
}
