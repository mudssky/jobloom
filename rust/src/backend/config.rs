//! Connection configuration. Secrets are intentionally excluded from Debug.

use crate::types::{DatabaseNamingConfig, FallbackPolicy};

/// SQLite connection policy. Schema changes require explicit opt-in.
#[derive(Clone, Default)]
pub struct SqliteConfig {
    pub dsn: String,
    pub naming: DatabaseNamingConfig,
    pub auto_migrate: bool,
}

/// PostgreSQL connection and optional LISTEN-based worker wakeups.
#[derive(Clone, Default)]
pub struct PostgresConfig {
    pub dsn: String,
    pub naming: DatabaseNamingConfig,
    pub auto_migrate: bool,
    pub enable_listen_notify: bool,
}

/// Standalone Redis namespace, retained execution count and failure policy.
#[derive(Clone)]
pub struct RedisConfig {
    pub url: String,
    pub key_prefix: String,
    pub history_limit: usize,
    pub fallback: FallbackPolicy,
}

impl Default for RedisConfig {
    fn default() -> Self {
        Self {
            url: "redis://localhost:6379/0".to_string(),
            key_prefix: "jobloom".to_string(),
            history_limit: 100,
            fallback: FallbackPolicy::FailClosed,
        }
    }
}

// Connection strings can contain credentials. Even a failed initialization
// must not make a configuration dump reveal the supplied DSN.
impl std::fmt::Debug for SqliteConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqliteConfig")
            .field("auto_migrate", &self.auto_migrate)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for PostgresConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgresConfig")
            .field("auto_migrate", &self.auto_migrate)
            .field("enable_listen_notify", &self.enable_listen_notify)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for RedisConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedisConfig")
            .field("history_limit", &self.history_limit)
            .field("fallback", &self.fallback)
            .finish_non_exhaustive()
    }
}
