use super::*;
use crate::{
    ConfigEntry, ConfigFilter, ConfigSchema, ConfigScopeType, ConfigStore, UpsertConfigRequest,
};

#[derive(Deserialize)]
struct ConfigRow {
    scope_type: ConfigScopeType,
    scope_id: String,
    namespace: String,
    config_json: Value,
    revision: i64,
    updated_by: Option<String>,
    updated_at: Time,
}

impl From<ConfigRow> for ConfigEntry {
    fn from(r: ConfigRow) -> Self {
        Self {
            scope_type: r.scope_type,
            scope_id: r.scope_id,
            namespace: r.namespace,
            config_json: r.config_json,
            revision: r.revision,
            updated_by: r.updated_by,
            updated_at: r.updated_at,
        }
    }
}

#[derive(Deserialize)]
struct SchemaRow {
    namespace: String,
    schema_json: Value,
    description: Option<String>,
    updated_at: Time,
}

impl From<SchemaRow> for ConfigSchema {
    fn from(r: SchemaRow) -> Self {
        Self {
            namespace: r.namespace,
            schema_json: r.schema_json,
            description: r.description,
            updated_at: r.updated_at,
        }
    }
}

#[derive(Deserialize)]
struct RevRow {
    revision: i64,
}

#[derive(Deserialize)]
struct CountRow {
    n: u64,
}

impl Session<'_> {
    pub(super) async fn get_config_entry(
        &mut self,
        scope_type: ConfigScopeType,
        scope_id: &str,
        namespace: &str,
    ) -> Result<Option<ConfigEntry>> {
        let (st, sid, ns) = crate::config::normalize_scope(scope_type, scope_id, namespace)?;
        let table = self.table("configs");
        let sql = format!(
            "SELECT scope_type,scope_id,namespace,config_json,revision,updated_by,updated_at \
             FROM {table} WHERE scope_type=$1 AND scope_id=$2 AND namespace=$3"
        );
        Ok(self
            .query::<ConfigRow>(sql, vec![st.as_str().into(), sid.into(), ns.into()])
            .await?
            .pop()
            .map(ConfigEntry::from))
    }

    pub(super) async fn clamp_global_limit(&mut self, queue: &str, mut limit: usize) -> Result<usize> {
        let jobs = self.table("jobs");
        if let Some(q_cfg) = self
            .get_config_entry(
                ConfigScopeType::Queue,
                queue,
                crate::config::RUNTIME_NAMESPACE,
            )
            .await?
            && let Some(cap) = crate::config::extract_runtime_global_limit(&q_cfg.config_json)
        {
            if self.layout.pg {
                let lock_key = format!(
                    "jobloom:glim:{}:{}:q:{queue}",
                    self.layout.names.schema().unwrap_or_default(),
                    self.layout.names.prefix()
                );
                self.execute(
                    "SELECT pg_advisory_xact_lock(hashtextextended($1,0))".into(),
                    vec![lock_key.into()],
                )
                .await?;
            }
            let running = self
                .query::<CountRow>(
                    format!("SELECT count(*) AS n FROM {jobs} WHERE queue=$1 AND status='running'"),
                    vec![queue.into()],
                )
                .await?
                .pop()
                .map(|r| r.n as usize)
                .unwrap_or(0);
            let rem = cap.saturating_sub(running);
            if rem == 0 {
                return Ok(0);
            }
            limit = limit.min(rem);
        }
        if let Some(g_cfg) = self
            .get_config_entry(
                ConfigScopeType::Global,
                crate::config::GLOBAL_SCOPE_ID,
                crate::config::RUNTIME_NAMESPACE,
            )
            .await?
            && let Some(cap) = crate::config::extract_runtime_global_limit(&g_cfg.config_json)
        {
            if self.layout.pg {
                let lock_key = format!(
                    "jobloom:glim:{}:{}:global",
                    self.layout.names.schema().unwrap_or_default(),
                    self.layout.names.prefix()
                );
                self.execute(
                    "SELECT pg_advisory_xact_lock(hashtextextended($1,0))".into(),
                    vec![lock_key.into()],
                )
                .await?;
            }
            let running = self
                .query::<CountRow>(
                    format!("SELECT count(*) AS n FROM {jobs} WHERE status='running'"),
                    vec![],
                )
                .await?
                .pop()
                .map(|r| r.n as usize)
                .unwrap_or(0);
            let rem = cap.saturating_sub(running);
            if rem == 0 {
                return Ok(0);
            }
            limit = limit.min(rem);
        }
        Ok(limit)
    }

    pub(super) async fn list_configs(&mut self, filter: ConfigFilter) -> Result<Vec<ConfigEntry>> {
        let mut clauses = Vec::new();
        let mut args = Vec::new();
        if let Some(ref ns) = filter.namespace {
            crate::config::validate_config_namespace(ns)?;
            let p = push(&mut args, ns.as_str());
            clauses.push(format!("namespace={p}"));
        }
        if let Some(st) = filter.scope_type {
            let p = push(&mut args, st.as_str());
            clauses.push(format!("scope_type={p}"));
        }
        if let Some(ref sid) = filter.scope_id {
            crate::config::validate_text(sid)?;
            let p = push(&mut args, sid.as_str());
            clauses.push(format!("scope_id={p}"));
        }
        let table = self.table("configs");
        let where_sql = if clauses.is_empty() {
            String::new()
        } else {
            format!(" WHERE {}", clauses.join(" AND "))
        };
        let col = self.by_id();
        let sql = format!(
            "SELECT scope_type,scope_id,namespace,config_json,revision,updated_by,updated_at \
             FROM {table}{where_sql} ORDER BY namespace{col},scope_type{col},scope_id{col}"
        );
        let rows: Vec<ConfigRow> = self.query(sql, args).await?;
        Ok(rows.into_iter().map(ConfigEntry::from).collect())
    }

    pub(super) async fn list_config_schemas(&mut self) -> Result<Vec<ConfigSchema>> {
        let table = self.table("config_schemas");
        let sql = format!(
            "SELECT namespace,schema_json,description,updated_at FROM {table} ORDER BY namespace{}",
            self.by_id()
        );
        let rows: Vec<SchemaRow> = self.query(sql, vec![]).await?;
        Ok(rows.into_iter().map(ConfigSchema::from).collect())
    }
}

#[async_trait]
impl<D: Database> ConfigStore for SqlBackend<D> {
    async fn upsert_config(&self, req: UpsertConfigRequest) -> Result<ConfigEntry> {
        let req = req.normalized()?;
        atomic!(self, s, {
            let now = s.now().await?;
            let table = s.table("configs");
            let lock = s.lock(false);
            let prev = s
                .query::<RevRow>(
                    format!(
                        "SELECT revision FROM {table} WHERE scope_type=$1 AND scope_id=$2 AND namespace=$3{lock}"
                    ),
                    vec![
                        req.scope_type.as_str().into(),
                        req.scope_id.clone().into(),
                        req.namespace.clone().into(),
                    ],
                )
                .await?
                .pop();
            let cur = prev.as_ref().map(|r| r.revision).unwrap_or(0);
            if let Some(exp) = req.expected_revision
                && cur != exp
            {
                return Err(state("expected_revision mismatch"));
            }
            let next_rev = cur + 1;
            if prev.is_some() {
                s.execute(
                    format!(
                        "UPDATE {table} SET config_json=$1,revision=$2,updated_by=$3,updated_at=$4 \
                         WHERE scope_type=$5 AND scope_id=$6 AND namespace=$7"
                    ),
                    vec![
                        Arg::Json(Some(req.config_json.clone())),
                        Arg::Number(Some(next_rev)),
                        Arg::Text(req.updated_by.clone()),
                        now.into(),
                        req.scope_type.as_str().into(),
                        req.scope_id.clone().into(),
                        req.namespace.clone().into(),
                    ],
                )
                .await?;
            } else {
                s.execute(
                    format!(
                        "INSERT INTO {table} (scope_type,scope_id,namespace,config_json,revision,updated_by,updated_at) \
                         VALUES ($1,$2,$3,$4,$5,$6,$7)"
                    ),
                    vec![
                        req.scope_type.as_str().into(),
                        req.scope_id.clone().into(),
                        req.namespace.clone().into(),
                        Arg::Json(Some(req.config_json.clone())),
                        Arg::Number(Some(next_rev)),
                        Arg::Text(req.updated_by.clone()),
                        now.into(),
                    ],
                )
                .await?;
            }
            s.wake().await?;
            Ok::<_, JobLoomError>(ConfigEntry {
                scope_type: req.scope_type,
                scope_id: req.scope_id,
                namespace: req.namespace,
                config_json: req.config_json,
                revision: next_rev,
                updated_by: req.updated_by,
                updated_at: now,
            })
        })
    }

    async fn delete_config(
        &self,
        scope_type: ConfigScopeType,
        scope_id: &str,
        namespace: &str,
    ) -> Result<bool> {
        let (st, sid, ns) = crate::config::normalize_scope(scope_type, scope_id, namespace)?;
        atomic!(self, s, {
            let table = s.table("configs");
            let n = s
                .execute(
                    format!(
                        "DELETE FROM {table} WHERE scope_type=$1 AND scope_id=$2 AND namespace=$3"
                    ),
                    vec![st.as_str().into(), sid.into(), ns.into()],
                )
                .await?;
            if n > 0 {
                s.wake().await?;
            }
            Ok::<_, JobLoomError>(n > 0)
        })
    }

    async fn get_config(
        &self,
        scope_type: ConfigScopeType,
        scope_id: &str,
        namespace: &str,
    ) -> Result<Option<ConfigEntry>> {
        read!(self, s, s.get_config_entry(scope_type, scope_id, namespace).await)
    }

    async fn upsert_config_schema(
        &self,
        namespace: &str,
        schema: Value,
        description: Option<String>,
    ) -> Result<ConfigSchema> {
        crate::config::validate_config_namespace(namespace)?;
        if let Some(ref desc) = description {
            crate::config::validate_text(desc)?;
        }
        crate::config::validate_config_schema(&schema)?;
        atomic!(self, s, {
            let now = s.now().await?;
            let table = s.table("config_schemas");
            s.execute(
                format!(
                    "INSERT INTO {table} (namespace,schema_json,description,updated_at) VALUES ($1,$2,$3,$4) \
                     ON CONFLICT(namespace) DO UPDATE SET schema_json=excluded.schema_json,\
                     description=excluded.description,updated_at=excluded.updated_at"
                ),
                vec![
                    namespace.into(),
                    Arg::Json(Some(schema.clone())),
                    Arg::Text(description.clone()),
                    now.into(),
                ],
            )
            .await?;
            Ok::<_, JobLoomError>(ConfigSchema {
                namespace: namespace.to_owned(),
                schema_json: schema,
                description,
                updated_at: now,
            })
        })
    }

    async fn get_config_schema(&self, namespace: &str) -> Result<Option<ConfigSchema>> {
        crate::config::validate_config_namespace(namespace)?;
        read!(self, s, {
            let table = s.table("config_schemas");
            Ok(s.query::<SchemaRow>(
                format!(
                    "SELECT namespace,schema_json,description,updated_at FROM {table} WHERE namespace=$1"
                ),
                vec![namespace.into()],
            )
            .await?
            .pop()
            .map(ConfigSchema::from))
        })
    }
}
