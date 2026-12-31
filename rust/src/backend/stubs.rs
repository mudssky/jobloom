//! Scaffold configurations for persistent & distributed backends.
//! See `docs/codex-handoff.md` (Milestone M1) for concrete implementation specs:
//! - SQLite: `sqlx` (`sqlite`) implementing `spec/v1/schema/sqlite.sql`
//! - PostgreSQL: `sqlx` (`postgres`) implementing `spec/v1/schema/postgres.sql` + `SKIP LOCKED` + `LISTEN/NOTIFY`
//! - Redis: `redis` crate implementing `spec/v1/redis-model.md` + `FallbackPolicy::FallbackMemory`

use crate::types::{DatabaseNamingConfig, FallbackPolicy};

#[derive(Debug, Clone)]
pub struct SqliteConfig {
    pub dsn: String,
    pub naming: DatabaseNamingConfig,
    pub auto_migrate: bool,
}

#[derive(Debug, Clone)]
pub struct PostgresConfig {
    pub dsn: String,
    pub naming: DatabaseNamingConfig,
    pub auto_migrate: bool,
    pub enable_listen_notify: bool,
}

#[derive(Debug, Clone)]
pub struct RedisConfig {
    pub url: String,
    pub key_prefix: String,
    pub history_limit: usize,
    pub fallback: FallbackPolicy,
}

impl Default for RedisConfig {
    fn default() -> Self {
        Self {
            url: "redis://127.0.0.1:6379/0".to_string(),
            key_prefix: "jobloom".to_string(),
            history_limit: 100,
            fallback: FallbackPolicy::FailClosed,
        }
    }
}
