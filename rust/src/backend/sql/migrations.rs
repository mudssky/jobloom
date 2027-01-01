//! Revisions 0001 and 0002 are the unrendered canonical files, not language-specific migrations.
use std::collections::HashSet;

use super::*;
use crate::backend::names::{TABLES, TABLES_0001, TABLES_0002, TABLES_0003};
use sha2::{Digest, Sha256};

pub(super) fn checksum(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut digest = String::with_capacity(64);
    for byte in Sha256::digest(bytes) {
        write!(&mut digest, "{byte:02x}").expect("writing to String");
    }
    digest
}

impl Layout {
    fn ddl_0001(&self) -> &'static str {
        if self.pg {
            include_str!("../../../contracts/postgres.sql")
        } else {
            include_str!("../../../contracts/sqlite.sql")
        }
    }

    fn ddl_0002(&self) -> &'static str {
        if self.pg {
            include_str!("../../../contracts/postgres_0002.sql")
        } else {
            include_str!("../../../contracts/sqlite_0002.sql")
        }
    }

    fn ddl_0003(&self) -> &'static str {
        if self.pg {
            include_str!("../../../contracts/postgres_0003.sql")
        } else {
            include_str!("../../../contracts/sqlite_0003.sql")
        }
    }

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
        Ok(out)
    }

    fn rendered(&self) -> Result<String> {
        Ok(format!(
            "{}\n{}\n{}",
            self.render(self.ddl_0001())?,
            self.render(self.ddl_0002())?,
            self.render(self.ddl_0003())?
        ))
    }
}

impl<D: Database> SqlBackend<D> {
    /// Render the canonical schema for inspection. Execution also verifies the
    /// migration history, acquires a lock and writes the original checksums.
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
    async fn apply_revision(&mut self, version: &str, canonical: &str, sum: &str) -> Result<()> {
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
        let found: HashSet<String> = self
            .query::<Table>(catalog, args)
            .await?
            .into_iter()
            .map(|t| t.name)
            .collect();
        let c1 = TABLES_0001
            .iter()
            .filter(|t| found.contains(&format!("{}{t}", names.prefix())))
            .count();
        let c2 = TABLES_0002
            .iter()
            .filter(|t| found.contains(&format!("{}{t}", names.prefix())))
            .count();
        let c3 = TABLES_0003
            .iter()
            .filter(|t| found.contains(&format!("{}{t}", names.prefix())))
            .count();
        let ddl1 = self.layout.ddl_0001();
        let ddl2 = self.layout.ddl_0002();
        let ddl3 = self.layout.ddl_0003();
        let sum1 = checksum(ddl1.as_bytes());
        let sum2 = checksum(ddl2.as_bytes());
        let sum3 = checksum(ddl3.as_bytes());
        let migrations = self.table("schema_migrations");

        if c1 == 0 && c2 == 0 && c3 == 0 {
            if !migrate {
                return Err(state("schema not initialized; enable explicit migration"));
            }
            self.apply_revision("0001", ddl1, &sum1).await?;
            self.apply_revision("0002", ddl2, &sum2).await?;
            self.apply_revision("0003", ddl3, &sum3).await?;
            return Ok(());
        }
        if c1 == TABLES_0001.len() && c2 == 0 && c3 == 0 {
            let records = self
                .query::<Version>(
                    format!("SELECT version,checksum FROM {migrations} ORDER BY version LIMIT 4"),
                    vec![],
                )
                .await?;
            if records.len() != 1 || records[0].version != "0001" || records[0].checksum != sum1 {
                return Err(state("unsupported migration history or checksum mismatch"));
            }
            if !migrate {
                return Err(state(
                    "schema at revision 0001 requires explicit migration to 0003",
                ));
            }
            self.apply_revision("0002", ddl2, &sum2).await?;
            self.apply_revision("0003", ddl3, &sum3).await?;
            return Ok(());
        }
        if c1 == TABLES_0001.len() && c2 == TABLES_0002.len() && c3 == 0 {
            let records = self
                .query::<Version>(
                    format!("SELECT version,checksum FROM {migrations} ORDER BY version LIMIT 4"),
                    vec![],
                )
                .await?;
            if records.len() != 2
                || records[0].version != "0001"
                || records[0].checksum != sum1
                || records[1].version != "0002"
                || records[1].checksum != sum2
            {
                return Err(state("unsupported migration history or checksum mismatch"));
            }
            if !migrate {
                return Err(state(
                    "schema at revision 0002 requires explicit migration to 0003",
                ));
            }
            self.apply_revision("0003", ddl3, &sum3).await?;
            return Ok(());
        }
        if c1 == TABLES_0001.len() && c2 == TABLES_0002.len() && c3 == TABLES_0003.len() {
            let records = self
                .query::<Version>(
                    format!("SELECT version,checksum FROM {migrations} ORDER BY version LIMIT 4"),
                    vec![],
                )
                .await?;
            if records.len() != 3
                || records[0].version != "0001"
                || records[0].checksum != sum1
                || records[1].version != "0002"
                || records[1].checksum != sum2
                || records[2].version != "0003"
                || records[2].checksum != sum3
            {
                return Err(state("unsupported migration history or checksum mismatch"));
            }
            return Ok(());
        }
        Err(state("unversioned or incomplete schema; migrate offline"))
    }
}
