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

    async fn cap_write_lock(
        &mut self,
        scope: ConfigScopeType,
        id: &str,
        namespace: &str,
    ) -> Result<()> {
        if namespace == crate::RUNTIME_NAMESPACE
            && matches!(scope, ConfigScopeType::Global | ConfigScopeType::Queue)
        {
            self.advisory("configs", &format!("{}:{id}", scope.as_str()), false)
                .await?;
        }
        Ok(())
    }

    pub(super) async fn clamp_global_limit(
        &mut self,
        queue: &str,
        mut limit: usize,
    ) -> Result<usize> {
        #[derive(Deserialize)]
        struct Ceiling {
            scope_type: ConfigScopeType,
            config_json: Value,
        }
        // A first runtime cap may be created while a claim is discovering
        // work. Shared locks leave unrelated queues concurrent in its absence.
        self.advisory("configs", "global:default", true).await?;
        self.advisory("configs", &format!("queue:{queue}"), true)
            .await?;
        // Serialize on the actual config rows, not a string derived from
        // the caller's schema spelling. All SDKs lock global before queue.
        let mut sql = format!(
            "SELECT scope_type,config_json FROM {} WHERE namespace=$1 AND \
             ((scope_type='global' AND scope_id=$2) OR (scope_type='queue' AND scope_id=$3))",
            self.table("configs")
        );
        if self.layout.pg {
            sql.push_str(r#" AND jsonb_typeof(config_json->'global_limit')='number' ORDER BY scope_type COLLATE "C" FOR UPDATE"#);
        }
        let caps = self
            .query::<Ceiling>(
                sql,
                vec![
                    crate::RUNTIME_NAMESPACE.into(),
                    crate::GLOBAL_SCOPE_ID.into(),
                    queue.into(),
                ],
            )
            .await?;
        for row in caps {
            let Some(cap) = crate::config::extract_runtime_global_limit(&row.config_json) else {
                continue;
            };
            let mut count = format!(
                "SELECT count(*) AS n FROM {} WHERE status='running'",
                self.table("jobs")
            );
            let mut args = Vec::new();
            if row.scope_type == ConfigScopeType::Queue {
                count.push_str(" AND queue=$1");
                args.push(queue.into());
            }
            let running = self
                .query::<CountRow>(count, args)
                .await?
                .pop()
                .ok_or_else(|| state("missing job count"))?
                .n as usize;
            limit = limit.min(cap.saturating_sub(running));
            if limit == 0 {
                break;
            }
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

    async fn config_schema(&mut self, namespace: &str) -> Result<Option<ConfigSchema>> {
        let table = self.table("config_schemas");
        Ok(self.query::<SchemaRow>(
            format!("SELECT namespace,schema_json,description,updated_at FROM {table} WHERE namespace=$1"),
            vec![namespace.into()],
        ).await?.pop().map(ConfigSchema::from))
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
            if req.namespace != crate::RUNTIME_NAMESPACE
                && let Some(schema) = s.config_schema(&req.namespace).await?
            {
                req.validate_against(&schema)?;
            }
            s.cap_write_lock(req.scope_type, &req.scope_id, &req.namespace)
                .await?;
            let now = s.now().await?;
            let table = s.table("configs");
            // SELECT FOR UPDATE does not lock an absent row. The unique key
            // arbitrates creates, and a failed comparison returns no revision.
            let mut args = vec![
                Arg::Json(Some(req.config_json.clone())),
                Arg::Text(req.updated_by.clone()),
                now.into(),
                req.scope_type.as_str().into(),
                req.scope_id.clone().into(),
                req.namespace.clone().into(),
            ];
            let sql = match req.expected_revision {
                Some(expected) if expected > 0 => {
                    args.push(expected.into());
                    format!(
                        "UPDATE {table} SET config_json=$1,updated_by=$2,updated_at=$3,revision=revision+1 \
                         WHERE scope_type=$4 AND scope_id=$5 AND namespace=$6 AND revision=$7 RETURNING revision"
                    )
                }
                expected => {
                    let action = if expected.is_none() {
                        "UPDATE SET config_json=excluded.config_json,updated_by=excluded.updated_by,\
                         updated_at=excluded.updated_at,revision=c.revision+1"
                    } else {
                        "NOTHING"
                    };
                    format!(
                        "INSERT INTO {table} AS c (config_json,updated_by,updated_at,scope_type,scope_id,namespace) \
                         VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT(scope_type,scope_id,namespace) DO {action} RETURNING revision"
                    )
                }
            };
            let next_rev = s
                .query::<RevRow>(sql, args)
                .await?
                .pop()
                .ok_or_else(|| state("expected_revision mismatch"))?
                .revision;
            s.notify_commit().await?;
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
            s.cap_write_lock(st, &sid, &ns).await?;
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
                s.notify_commit().await?;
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
        read!(
            self,
            s,
            s.get_config_entry(scope_type, scope_id, namespace).await
        )
    }

    async fn upsert_config_schema(
        &self,
        namespace: &str,
        schema: Value,
        description: Option<String>,
    ) -> Result<ConfigSchema> {
        crate::config::validate_registration(namespace, &schema, description.as_deref())?;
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
        read!(self, s, s.config_schema(namespace).await)
    }
}
