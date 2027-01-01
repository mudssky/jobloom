//! Typed SQLx adapters with a shared row protocol. SQLite serializes its
//! independent writers at BEGIN IMMEDIATE. PostgreSQL uses per-entity locks;
//! a Run is always locked before its Job, and a Job before its Attempt.
use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::Value;
use sqlx::{Database, Pool, Transaction};
use uuid::Uuid;

use super::{add_ms, deadline, instant, invalid, millis, optional};
use crate::{
    Attempt, AttemptStatus, Backend, BackendMode, CacheStore, ClaimRequest, ClaimedJob,
    DatabaseNames, EnqueueOutcome, EnqueueRequest, Job, JobFilter, JobLease, JobLoom, JobLoomError,
    JobStatus, LeaderGuard, LeaderLock, OpsReader, Page, QueueStats, QueueStore, RerunKind,
    ResourceLimit, Result, Run, RunControlStatus, RunFilter, RunStatus, RunStore, ScheduleClaim,
    ScheduleDef, ScheduleLease, ScheduleMode, ScheduleRun, ScheduleRunStatus, ScheduleState,
    ScheduleStore, SubmitRunItem, SubmitRunRequest, TriggerSource, Worker, WorkerFilter,
};
use driver::{Arg, Driver, Record, Session, commit_failure, failure, placeholders, push};

type Time = DateTime<Utc>;

fn missing(id: &str) -> JobLoomError {
    JobLoomError::NotFound(id.to_owned())
}
fn state(msg: &str) -> JobLoomError {
    JobLoomError::InvalidStateTransition(msg.to_owned())
}
fn stale(id: &str) -> JobLoomError {
    JobLoomError::FencingMismatch {
        job_id: id.to_owned(),
    }
}
fn new_id() -> String {
    Uuid::new_v4().to_string()
}

/// Drop rolls back all changes on any early error, including a lost fence.
/// Never put a host-owned transaction or business callback inside this macro.
macro_rules! atomic {
    ($store:expr, $s:ident, $operation:expr) => {{
        let mut tx = $store.begin_write().await?;
        let (value, wake) = {
            let mut $s = $store.session(&mut tx);
            ($operation?, $s.wake_after_commit)
        };
        tx.commit().await.map_err(commit_failure)?;
        if wake {
            $store.wake.notify_waiters();
        }
        Ok(value)
    }};
}

macro_rules! read {
    ($store:expr, $s:ident, $operation:expr) => {{
        let mut connection = $store.pool.acquire().await.map_err(failure)?;
        let mut $s = $store.session(&mut connection);
        $operation
    }};
}

mod claim;
#[cfg(test)]
mod claim_tests;
mod configs;
mod dispatch;
mod driver;
mod finishes;
mod governance;
#[cfg(feature = "postgres")]
mod listener;
mod migrations;
mod queue;
mod reader;
mod retention;
mod runs;
mod schedules;
mod workers;

struct Layout {
    scans: claim::Scans,
    names: DatabaseNames,
    pg: bool,
    channel: Option<String>,
    listen: bool,
}

/// A typed pool wrapper. Use SqliteBackend or PostgresBackend to construct one.
pub struct SqlBackend<D: Database> {
    pool: Pool<D>,
    layout: Layout,
    wake: Arc<tokio::sync::Notify>,
    driver: for<'a> fn(&'a mut D::Connection) -> Driver<'a>,
    #[cfg(feature = "postgres")]
    listener: Option<Arc<listener::Listener>>,
}

#[cfg(feature = "sqlite")]
/// SQLite 3.37+ with per-connection foreign keys and bounded contention.
pub type SqliteBackend = SqlBackend<sqlx::Sqlite>;

#[cfg(feature = "postgres")]
/// Distributed SQL backend using SKIP LOCKED and generation-fenced lease rows.
pub type PostgresBackend = SqlBackend<sqlx::Postgres>;

#[cfg(feature = "postgres")]
/// The PG backend implements LeaderLock directly; the authority is durable
/// and does not depend on whether the pool has noticed a lost TCP session.
pub type PostgresLeaderLock = PostgresBackend;

impl<D: Database> SqlBackend<D> {
    /// Pool for application transactions that include an enqueue.
    pub fn pool(&self) -> &Pool<D> {
        &self.pool
    }

    fn session<'a>(&'a self, conn: &'a mut D::Connection) -> Session<'a> {
        Session {
            driver: (self.driver)(conn),
            layout: &self.layout,
            wake_after_commit: false,
        }
    }

    async fn begin_write(&self) -> Result<Transaction<'static, D>> {
        if self.layout.pg {
            return self.pool.begin().await.map_err(failure);
        }
        for retry in 0..=2 {
            match self
                .pool
                .begin_with("BEGIN IMMEDIATE")
                .await
                .map_err(failure)
            {
                Err(JobLoomError::SqliteBusy { .. }) if retry < 2 => {
                    tokio::time::sleep(Duration::from_millis((8 << retry) + fastrand::u64(0..8)))
                        .await;
                }
                other => return other,
            }
        }
        unreachable!()
    }

    /// Enqueue inside a caller-owned, same-database transaction. This neither
    /// commits nor retries; a busy snapshot must be restarted by the owner.
    pub async fn enqueue_in_tx(
        &self,
        tx: &mut Transaction<'_, D>,
        request: EnqueueRequest,
    ) -> Result<EnqueueOutcome> {
        self.session(tx).admit(request).await
    }
}

#[cfg(feature = "sqlite")]
impl SqliteBackend {
    /// Open a managed file in WAL mode. Only create files when explicitly migrating.
    pub async fn connect(cfg: crate::SqliteConfig) -> Result<Self> {
        use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions};
        cfg.naming.sqlite()?;
        let file = cfg
            .dsn
            .parse::<SqliteConnectOptions>()
            .map_err(|_| invalid("invalid SQLite path"))?
            .create_if_missing(cfg.auto_migrate)
            .foreign_keys(true)
            .busy_timeout(Duration::from_secs(5))
            .journal_mode(SqliteJournalMode::Wal);
        let max = if cfg.dsn.contains(":memory:") { 1 } else { 8 };
        let pool = SqlitePoolOptions::new()
            .max_connections(max)
            .connect_with(file)
            .await
            .map_err(failure)?;
        Self::from_pool(pool, cfg.naming, cfg.auto_migrate).await
    }

    /// Attach without changing a host pool's journal mode. The owner must
    /// enable foreign_keys and busy_timeout on every connection it creates.
    pub async fn from_pool(
        pool: sqlx::SqlitePool,
        naming: crate::DatabaseNamingConfig,
        auto_migrate: bool,
    ) -> Result<Self> {
        let layout = Layout {
            scans: claim::Scans::default(),
            names: naming.sqlite()?,
            pg: false,
            channel: None,
            listen: false,
        };
        let store = Self {
            pool,
            layout,
            wake: Arc::default(),
            driver: |c| Driver::Sqlite(c),
            #[cfg(feature = "postgres")]
            listener: None,
        };
        store.prepare(auto_migrate).await?;
        Ok(store)
    }
}

#[cfg(feature = "postgres")]
impl PostgresBackend {
    /// Open PostgreSQL with explicit schema initialization and wakeup policy.
    pub async fn connect(cfg: crate::PostgresConfig) -> Result<Self> {
        cfg.naming.postgres()?;
        let pool = sqlx::PgPool::connect(&cfg.dsn).await.map_err(failure)?;
        Self::from_pool(pool, cfg.naming, cfg.auto_migrate, cfg.enable_listen_notify).await
    }

    /// Attach to an application pool. LISTEN uses a shared dedicated session
    /// with the same connection options. Use polling with transaction proxies.
    pub async fn from_pool(
        pool: sqlx::PgPool,
        naming: crate::DatabaseNamingConfig,
        auto_migrate: bool,
        listen: bool,
    ) -> Result<Self> {
        let mut naming = naming;
        if naming.schema.is_none() {
            naming.schema = Some(
                sqlx::query_scalar::<_, String>("SELECT current_schema()::text")
                    .fetch_one(&pool)
                    .await
                    .map_err(failure)?,
            );
        }
        let names = naming.postgres()?;
        let raw = format!("{}:{}", names.schema().unwrap_or_default(), names.prefix());
        let channel = format!("jlq_{:.32}", migrations::checksum(raw.as_bytes()));
        let layout = Layout {
            scans: claim::Scans::default(),
            names,
            pg: true,
            channel: Some(channel.clone()),
            listen,
        };
        let mut store = Self {
            pool,
            layout,
            wake: Arc::default(),
            driver: |c| Driver::Pg(c),
            listener: None,
        };
        store.prepare(auto_migrate).await?;
        if listen {
            let listener = listener::Listener::shared(&store.pool, channel).await?;
            store.wake = listener.wake.clone();
            store.listener = Some(listener);
        }
        Ok(store)
    }
}

impl JobLoom {
    #[cfg(feature = "sqlite")]
    /// Create a managed SQLite queue. For a shared host database configure
    /// SqliteBackend explicitly instead of enabling implicit migrations.
    pub async fn sqlite(path: impl Into<String>) -> Result<Self> {
        let backend = SqliteBackend::connect(crate::SqliteConfig {
            dsn: path.into(),
            auto_migrate: true,
            ..Default::default()
        })
        .await?;
        Ok(Self::with_backend("default", Arc::new(backend)))
    }

    #[cfg(feature = "postgres")]
    /// Construct a facade over an explicitly configured PostgreSQL store.
    pub async fn postgres(config: crate::PostgresConfig) -> Result<Self> {
        Ok(Self::with_backend(
            "default",
            Arc::new(PostgresBackend::connect(config).await?),
        ))
    }
}

#[async_trait]
impl<D: Database> Backend for SqlBackend<D> {
    fn mode(&self) -> BackendMode {
        if self.layout.pg {
            BackendMode::Postgres
        } else {
            BackendMode::Sqlite
        }
    }
    async fn now(&self) -> Result<Time> {
        read!(self, s, s.now().await)
    }
    fn cache_store(&self) -> Option<&dyn CacheStore> {
        Some(self)
    }
    fn dispatch_store(&self) -> Option<&dyn crate::DispatchStore> {
        Some(self)
    }
    fn governance_store(&self) -> Option<&dyn crate::GovernanceStore> {
        Some(self)
    }
    fn retention_store(&self) -> Option<&dyn super::RetentionStore> {
        Some(self)
    }
    fn leader_lock(&self) -> Option<&dyn LeaderLock> {
        Some(self)
    }
    fn listen_notify_enabled(&self) -> bool {
        self.layout.listen
    }
    async fn wait_for_revocation(&self, lease: &JobLease) {
        if !self.layout.listen {
            return std::future::pending().await;
        }
        // A hint can concern any queue or config. Inspect only the original
        // proof, never read payloads or take a lock on another owner's Job.
        let table = self.layout.names.table("jobs").expect("known v1 table");
        let sql = format!(
            "SELECT id FROM {table} WHERE id=$1 AND active_attempt_id=$2
            AND fencing_token=$3 AND status='running' AND locked_until>clock_timestamp()"
        );
        loop {
            self.wake.notified().await;
            // Coalesce bursts per subscriber; regular heartbeats keep
            // running even if the notification path or this probe stalls.
            tokio::time::sleep(Duration::from_millis(20)).await;
            let Ok(mut connection) = self.pool.acquire().await else {
                continue;
            };
            let mut session = self.session(&mut connection);
            let args = vec![
                lease.job_id.as_str().into(),
                lease.attempt_id.as_str().into(),
                lease.fencing_token.into(),
            ];
            if session
                .query::<Value>(sql.clone(), args)
                .await
                .is_ok_and(|rows| rows.is_empty())
            {
                return;
            }
        }
    }
    async fn wait_for_work(&self, _queue: &str, limit: Duration) {
        let _ = tokio::time::timeout(limit, self.wake.notified()).await;
    }
}

impl Session<'_> {
    async fn wake(&mut self) -> Result<()> {
        self.notify_commit().await
    }

    // Config changes notify listening peers even on a polling writer.
    async fn notify_commit(&mut self) -> Result<()> {
        if let Some(channel) = &self.layout.channel {
            self.execute(
                "SELECT pg_notify($1, '')".into(),
                vec![channel.clone().into()],
            )
            .await?;
        } else {
            self.wake_after_commit = true;
        }
        Ok(())
    }
}
