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
use driver::{Arg, Driver, Record, Session, commit_failure, failure, push};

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
        let value = {
            let mut $s = $store.session(&mut tx);
            $operation?
        };
        tx.commit().await.map_err(commit_failure)?;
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

mod configs;
mod driver;
mod migrations;
mod queue;
mod reader;
mod retention;
mod runs;
mod schedules;
mod workers;

struct Layout {
    names: DatabaseNames,
    pg: bool,
    channel: Option<String>,
}

/// A typed pool wrapper. Use SqliteBackend or PostgresBackend to construct one.
pub struct SqlBackend<D: Database> {
    pool: Pool<D>,
    layout: Layout,
    driver: for<'a> fn(&'a mut D::Connection) -> Driver<'a>,
    #[cfg(feature = "postgres")]
    listener: Option<Listener>,
}

#[cfg(feature = "postgres")]
struct Listener {
    wake: Arc<tokio::sync::Notify>,
    task: tokio::task::JoinHandle<()>,
}

#[cfg(feature = "postgres")]
impl Drop for Listener {
    fn drop(&mut self) {
        self.task.abort();
    }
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
            names: naming.sqlite()?,
            pg: false,
            channel: None,
        };
        let store = Self {
            pool,
            layout,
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

    /// Attach to an application pool. LISTEN reserves one pool connection;
    /// supply at least two connections or use plain bounded polling.
    pub async fn from_pool(
        pool: sqlx::PgPool,
        naming: crate::DatabaseNamingConfig,
        auto_migrate: bool,
        listen: bool,
    ) -> Result<Self> {
        let names = naming.postgres()?;
        let channel = if listen {
            if pool.options().get_max_connections() < 2 {
                return Err(invalid("LISTEN needs a second connection"));
            }
            let raw = format!("{}:{}", names.schema().unwrap_or_default(), names.prefix());
            Some(format!("jlq_{:.32}", migrations::checksum(raw.as_bytes())))
        } else {
            None
        };
        let layout = Layout {
            names,
            pg: true,
            channel,
        };
        let mut store = Self {
            pool,
            layout,
            driver: |c| Driver::Pg(c),
            listener: None,
        };
        store.prepare(auto_migrate).await?;
        if let Some(channel) = &store.layout.channel {
            let mut pg = sqlx::postgres::PgListener::connect_with(&store.pool)
                .await
                .map_err(failure)?;
            pg.listen(channel).await.map_err(failure)?;
            let wake = Arc::new(tokio::sync::Notify::new());
            let signal = wake.clone();
            let task = tokio::spawn(async move {
                loop {
                    match pg.recv().await {
                        Ok(_) => signal.notify_waiters(),
                        Err(sqlx::Error::PoolClosed) => break,
                        Err(_) => tokio::time::sleep(Duration::from_secs(1)).await,
                    }
                }
            });
            store.listener = Some(Listener { wake, task });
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
    fn retention_store(&self) -> Option<&dyn super::RetentionStore> {
        Some(self)
    }
    fn leader_lock(&self) -> Option<&dyn LeaderLock> {
        Some(self)
    }
    async fn wait_for_work(&self, _queue: &str, limit: Duration) {
        #[cfg(feature = "postgres")]
        if let Some(listener) = &self.listener {
            let _ = tokio::time::timeout(limit, listener.wake.notified()).await;
            return;
        }
        tokio::time::sleep(limit).await;
    }
}

impl Session<'_> {
    async fn wake(&mut self) -> Result<()> {
        if let Some(channel) = &self.layout.channel {
            self.execute(
                "SELECT pg_notify($1, '')".into(),
                vec![channel.clone().into()],
            )
            .await?;
        }
        Ok(())
    }
}
