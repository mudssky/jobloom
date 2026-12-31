//! Revision 0001 is the unrendered file, not a language-specific migration.
use super::*;
use sha2::{Digest, Sha256};

pub(super) fn checksum(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut digest = String::with_capacity(64);
    for byte in Sha256::digest(bytes) {
        write!(&mut digest, "{byte:02x}").expect("writing to String");
    }
    digest
}

const TABLES: &[&str] = &[
    "schema_migrations",
    "jobs",
    "attempts",
    "runs",
    "schedules",
    "schedule_runs",
    "cache",
    "leader_leases",
];

impl Layout {
    fn ddl(&self) -> &'static str {
        if self.pg {
            include_str!("../../../contracts/postgres.sql")
        } else {
            include_str!("../../../contracts/sqlite.sql")
        }
    }

    // Tokens are taken from the trusted baseline, not from user SQL. Only
    // allowlisted names are rendered; an index cannot be schema-qualified.
    fn rendered(&self) -> Result<String> {
        let mut out = String::new();
        for piece in self
            .ddl()
            .split_inclusive(|ch: char| !ch.is_ascii_alphanumeric() && ch != '_')
        {
            let word = piece.trim_end_matches(|ch: char| !ch.is_ascii_alphanumeric() && ch != '_');
            if let Some(suffix) = word.strip_prefix("jobloom_") {
                out.push_str(&self.names.table(suffix)?);
            } else if word.starts_with("idx_jobloom_") || word.starts_with("uq_jobloom_") {
                out.push_str(&self.names.index(&word.replacen("jobloom_", "", 1))?);
            } else {
                out.push_str(word);
            }
            out.push_str(&piece[word.len()..]);
        }
        Ok(out)
    }
}

impl<D: Database> SqlBackend<D> {
    /// Render the baseline for inspection. Execution also verifies the
    /// migration history, acquires a lock and writes the original checksum.
    pub fn schema_sql(&self) -> Result<String> {
        self.layout.rendered()
    }

    pub(super) async fn prepare(&self, migrate: bool) -> Result<()> {
        if migrate {
            atomic!(self, s, s.migration(true).await)
        } else {
            read!(self, s, s.migration(false).await)
        }
    }
}

#[derive(Deserialize)]
struct Version {
    version: String,
    checksum: String,
}

impl Session<'_> {
    async fn migration(&mut self, migrate: bool) -> Result<()> {
        let names = &self.layout.names;
        if self.layout.pg && migrate {
            let ns = format!(
                "jobloom:migrate:{}:{}",
                names.schema().unwrap_or_default(),
                names.prefix()
            );
            self.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended($1,0))".into(),
                vec![ns.into()],
            )
            .await?;
            if let Some(schema) = names.schema() {
                self.execute(format!("CREATE SCHEMA IF NOT EXISTS \"{schema}\""), vec![])
                    .await?;
            }
        }
        #[derive(Deserialize)]
        struct Table {
            name: String,
        }
        let mut args = Vec::new();
        let models = TABLES
            .iter()
            .map(|t| push(&mut args, format!("{}{t}", names.prefix())))
            .collect::<Vec<_>>()
            .join(",");
        let catalog = if self.layout.pg {
            let schema = push(&mut args, Arg::Text(names.schema().map(str::to_owned)));
            format!(
                "SELECT tablename::text AS name FROM pg_catalog.pg_tables WHERE schemaname=COALESCE({schema},current_schema()::text) AND tablename IN ({models})"
            )
        } else {
            "SELECT name FROM sqlite_schema WHERE type='table' AND name IN (".to_owned()
                + &models
                + ")"
        };
        let tables = self.query::<Table>(catalog, args).await?;
        let checksum = checksum(self.layout.ddl().as_bytes());
        let migrations = self.table("schema_migrations");
        if !tables.is_empty() {
            if tables.len() != TABLES.len()
                || !tables
                    .iter()
                    .any(|t| t.name == format!("{}schema_migrations", names.prefix()))
            {
                return Err(state("unversioned or incomplete schema; migrate offline"));
            }
            let records = self
                .query::<Version>(
                    format!("SELECT version,checksum FROM {migrations} LIMIT 2"),
                    vec![],
                )
                .await?;
            if records.len() != 1 || records[0].version != "0001" || records[0].checksum != checksum
            {
                return Err(state("unsupported migration history or checksum mismatch"));
            }
            return Ok(());
        }
        if !migrate {
            return Err(state("schema not initialized; enable explicit migration"));
        }
        let ddl = self.layout.rendered()?;
        for statement in ddl.split(';').map(str::trim).filter(|s| !s.is_empty()) {
            self.execute(statement.into(), vec![]).await?;
        }
        let now = self.now().await?;
        self.execute(
            format!("INSERT INTO {migrations}(version,checksum,applied_at) VALUES ('0001',$1,$2)"),
            vec![checksum.into(), now.into()],
        )
        .await?;
        Ok(())
    }
}
