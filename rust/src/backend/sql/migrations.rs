//! Verify an exact prefix of the canonical ledger before applying any new DDL.
use std::collections::HashSet;

use super::*;
use crate::backend::names::{REVISIONS, Revision, tables};
use sha2::{Digest, Sha256};

pub(super) fn checksum(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut digest = String::with_capacity(64);
    for byte in Sha256::digest(bytes) {
        write!(&mut digest, "{byte:02x}").expect("writing to String");
    }
    digest
}

impl Revision {
    fn source(&self, pg: bool) -> (&'static str, &'static str) {
        let (version, sqlite, postgres) = self.sql;
        (version, if pg { postgres } else { sqlite })
    }
}

impl Layout {
    // Tokens are taken from the trusted canonical DDL, not from user SQL. Only
    // allowlisted names are rendered; an index cannot be schema-qualified.
    fn render(&self, source: &str) -> Result<String> {
        let mut out = String::new();
        for piece in source.split_inclusive(|ch: char| !ch.is_ascii_alphanumeric() && ch != '_') {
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
        // Only the verified ledger provides idempotence. A host index with
        // the same name must abort this transaction, not disable uniqueness.
        Ok(out.replace(" IF NOT EXISTS ", " "))
    }
}

impl<D: Database> SqlBackend<D> {
    /// Render the canonical schema for inspection. Execution also verifies the
    /// migration history, acquires a lock and writes the original checksums.
    pub fn schema_sql(&self) -> Result<String> {
        REVISIONS
            .iter()
            .map(|r| self.layout.render(r.source(self.layout.pg).1))
            .collect::<Result<Vec<_>>>()
            .map(|parts| parts.join("\n"))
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
    async fn apply_revision(&mut self, revision: &Revision) -> Result<()> {
        let (version, canonical) = revision.source(self.layout.pg);
        let sum = checksum(canonical.as_bytes());
        let ddl = self.layout.render(canonical)?;
        for statement in ddl.split(';').map(str::trim).filter(|s| !s.is_empty()) {
            self.execute(statement.into(), vec![]).await?;
        }
        let now = self.now().await?;
        let migrations = self.table("schema_migrations");
        self.execute(
            format!("INSERT INTO {migrations}(version,checksum,applied_at) VALUES ($1,$2,$3)"),
            vec![version.into(), sum.into(), now.into()],
        )
        .await?;
        Ok(())
    }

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
        let models = tables()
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
        let found: HashSet<String> = self
            .query::<Table>(catalog, args)
            .await?
            .into_iter()
            .map(|t| t.name)
            .collect();
        let installed = self.verified_prefix(found).await?;
        if !migrate && installed != REVISIONS.len() {
            return Err(state("schema requires explicit migration"));
        }
        for revision in &REVISIONS[installed..] {
            self.apply_revision(revision).await?;
        }
        Ok(())
    }

    async fn verified_prefix(&mut self, mut found: HashSet<String>) -> Result<usize> {
        if found.is_empty() {
            return Ok(0);
        }
        let prefix = self.layout.names.prefix();
        if !found.contains(&format!("{prefix}schema_migrations")) {
            return Err(state("unversioned schema; migrate offline"));
        }
        let migrations = self.table("schema_migrations");
        let rows = self
            .query::<Version>(
                format!("SELECT version,checksum FROM {migrations} ORDER BY version LIMIT $1"),
                vec![(REVISIONS.len() as i64 + 1).into()],
            )
            .await?;
        if rows.is_empty() || rows.len() > REVISIONS.len() {
            return Err(state("unsupported migration history"));
        }
        for (row, revision) in rows.iter().zip(REVISIONS) {
            let (version, source) = revision.source(self.layout.pg);
            if row.version != version || row.checksum != checksum(source.as_bytes()) {
                return Err(state("unsupported migration history or checksum mismatch"));
            }
            for table in revision.tables {
                if !found.remove(&format!("{prefix}{table}")) {
                    return Err(state("incomplete schema; migrate offline"));
                }
            }
        }
        if !found.is_empty() {
            return Err(state("unexpected tables ahead of migration history"));
        }
        Ok(rows.len())
    }
}
