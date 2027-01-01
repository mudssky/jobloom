//! Only these logical entities can become SQL identifiers. Values still
//! need bind parameters; quoting a qualified name as one string is invalid.
use crate::{DatabaseNamingConfig, JobLoomError, Result};

// One ordered catalog drives both the namespace allowlist and migration checks.
// Do not embed SQL in a build without either SQL driver.
pub(super) struct Revision {
    pub(super) tables: &'static [&'static str],
    #[cfg(any(feature = "sqlite", feature = "postgres"))]
    pub(super) sql: (&'static str, &'static str, &'static str),
}

pub(super) const REVISIONS: &[Revision] = &[
    Revision {
        tables: &[
            "schema_migrations",
            "runs",
            "jobs",
            "attempts",
            "schedules",
            "schedule_runs",
            "leader_leases",
            "cache",
        ],
        #[cfg(any(feature = "sqlite", feature = "postgres"))]
        sql: (
            "0001",
            include_str!("../../contracts/sqlite.sql"),
            include_str!("../../contracts/postgres.sql"),
        ),
    },
    Revision {
        tables: &["workers", "resource_limits"],
        #[cfg(any(feature = "sqlite", feature = "postgres"))]
        sql: (
            "0002",
            include_str!("../../contracts/sqlite_0002.sql"),
            include_str!("../../contracts/postgres_0002.sql"),
        ),
    },
    Revision {
        tables: &["configs", "config_schemas"],
        #[cfg(any(feature = "sqlite", feature = "postgres"))]
        sql: (
            "0003",
            include_str!("../../contracts/sqlite_0003.sql"),
            include_str!("../../contracts/postgres_0003.sql"),
        ),
    },
    Revision {
        tables: &["queue_pauses"],
        #[cfg(any(feature = "sqlite", feature = "postgres"))]
        sql: (
            "0004",
            include_str!("../../contracts/sqlite_0004.sql"),
            include_str!("../../contracts/postgres_0004.sql"),
        ),
    },
    Revision {
        tables: &["run_finishes"],
        #[cfg(any(feature = "sqlite", feature = "postgres"))]
        sql: (
            "0005",
            include_str!("../../contracts/sqlite_0005.sql"),
            include_str!("../../contracts/postgres_0005.sql"),
        ),
    },
    Revision {
        tables: &["job_steps"],
        #[cfg(any(feature = "sqlite", feature = "postgres"))]
        sql: (
            "0006",
            include_str!("../../contracts/sqlite_0006.sql"),
            include_str!("../../contracts/postgres_0006.sql"),
        ),
    },
];

pub(super) fn tables() -> impl Iterator<Item = &'static str> {
    REVISIONS.iter().flat_map(|r| r.tables.iter().copied())
}

const INDEXES: &[&str] = &[
    "idx_runs_status_created",
    "idx_runs_recent",
    "idx_jobs_claim",
    "idx_jobs_conc",
    "uq_jobs_active_dedup",
    "idx_jobs_lease",
    "idx_jobs_run",
    "uq_jobs_receipt",
    "idx_jobs_recent",
    "idx_jobs_finished",
    "uq_attempts_job",
    "uq_attempts_token",
    "idx_schedules_due",
    "idx_schedule_runs_sched",
    "uq_schedule_tick",
    "idx_schedule_live",
    "idx_schedule_gc",
    "idx_cache_expires",
    "idx_workers_exp",
    "idx_configs_rev",
    "uq_pause_queue",
    "uq_pause_type",
    "idx_pauses_recent",
    "idx_pauses_queue",
    "idx_jobs_key_claim",
    "idx_jobs_expiry",
    "idx_jobs_dead",
    "idx_workers_offline",
    "idx_schedules_seek",
    "idx_deliveries",
];

/// Validated namespace for a single host database. Construct through
/// [DatabaseNamingConfig::sqlite] or [DatabaseNamingConfig::postgres].
#[derive(Debug, Clone)]
pub struct DatabaseNames {
    schema: Option<String>,
    prefix: String,
}

fn invalid() -> JobLoomError {
    JobLoomError::InvalidArgument("invalid or overlong SQL identifier".into())
}

fn validate(name: &str) -> Result<()> {
    if name.is_empty()
        || name.len() > 63
        || name.as_bytes()[0].is_ascii_digit()
        || !name
            .bytes()
            .all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == b'_')
    {
        return Err(invalid());
    }
    Ok(())
}

impl DatabaseNamingConfig {
    /// Build SQLite identifiers; a PostgreSQL schema is irrelevant here.
    pub fn sqlite(&self) -> Result<DatabaseNames> {
        self.names(None)
    }

    /// Validate and independently quote PostgreSQL schema, tables and indexes.
    pub fn postgres(&self) -> Result<DatabaseNames> {
        self.names(self.schema.clone())
    }

    fn names(&self, schema: Option<String>) -> Result<DatabaseNames> {
        if let Some(name) = &schema {
            validate(name)?;
        }
        let prefix = if self.table_prefix.is_empty() {
            Self::default().table_prefix
        } else {
            self.table_prefix.clone()
        };
        validate(&prefix)?;
        // PostgreSQL silently truncates identifiers beyond NAMEDATALEN - 1.
        if tables()
            .chain(INDEXES.iter().copied())
            .any(|name| prefix.len() + name.len() > 63)
        {
            return Err(invalid());
        }
        Ok(DatabaseNames { schema, prefix })
    }
}

impl DatabaseNames {
    /// Validated, unquoted schema, for catalog lookups using bind parameters.
    pub fn schema(&self) -> Option<&str> {
        self.schema.as_deref()
    }

    /// Validated physical prefix. Do not append arbitrary user input to it.
    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    /// Qualified, separately quoted SQL table name (e.g. logical "jobs").
    pub fn table(&self, logical: &str) -> Result<String> {
        if !tables().any(|name| name == logical) {
            return Err(invalid());
        }
        let table = format!(r#""{}{logical}""#, self.prefix);
        Ok(match &self.schema {
            Some(schema) => format!(r#""{schema}".{table}"#),
            None => table,
        })
    }

    /// Quoted index name (e.g. logical "idx_jobs_claim"). PostgreSQL
    /// derives its schema from the indexed table, not the index identifier.
    pub fn index(&self, logical: &str) -> Result<String> {
        if !INDEXES.contains(&logical) {
            return Err(invalid());
        }
        let (kind, suffix) = logical.split_once('_').ok_or_else(invalid)?;
        Ok(format!(r#""{kind}_{}{suffix}""#, self.prefix))
    }
}
