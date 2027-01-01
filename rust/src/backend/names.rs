//! Only these logical entities can become SQL identifiers. Values still
//! need bind parameters; quoting a qualified name as one string is invalid.
use crate::{DatabaseNamingConfig, JobLoomError, Result};

// Keep the identifier allowlist and migration catalog check in DDL order.
#[cfg(any(feature = "sqlite", feature = "postgres"))]
pub(super) const TABLES_0001: &[&str] = &[
    "schema_migrations",
    "runs",
    "jobs",
    "attempts",
    "schedules",
    "schedule_runs",
    "leader_leases",
    "cache",
];
#[cfg(any(feature = "sqlite", feature = "postgres"))]
pub(super) const TABLES_0002: &[&str] = &["workers", "resource_limits"];
#[cfg(any(feature = "sqlite", feature = "postgres"))]
pub(super) const TABLES_0003: &[&str] = &["configs", "config_schemas"];
pub(super) const TABLES: &[&str] = &[
    "schema_migrations",
    "runs",
    "jobs",
    "attempts",
    "schedules",
    "schedule_runs",
    "leader_leases",
    "cache",
    "workers",
    "resource_limits",
    "configs",
    "config_schemas",
];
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
        if TABLES
            .iter()
            .chain(INDEXES)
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
        if !TABLES.contains(&logical) {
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
