//! Minimal common SQLx boundary. SQL fragments come from this module, fixed
//! statements and validated DatabaseNames. Every value is bound, never rendered.
use super::*;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Map;
use sqlx::{AssertSqlSafe, Column, Row, TypeInfo, ValueRef};

pub(super) enum Driver<'a> {
    #[cfg(feature = "sqlite")]
    Sqlite(&'a mut sqlx::SqliteConnection),
    #[cfg(feature = "postgres")]
    Pg(&'a mut sqlx::PgConnection),
}

pub(super) struct Session<'a> {
    pub driver: Driver<'a>,
    pub layout: &'a Layout,
    pub wake_after_commit: bool,
}

pub(super) fn failure(err: sqlx::Error) -> JobLoomError {
    if let sqlx::Error::Database(db) = &err {
        if db.is_unique_violation() {
            return JobLoomError::AlreadyExists("active key, receipt or occurrence".into());
        }
        if let Some(code) = db.code().and_then(|c| c.parse::<i32>().ok())
            && matches!(code, 5 | 261 | 517 | 773)
        {
            return JobLoomError::SqliteBusy { code };
        }
        if matches!(db.code().as_deref(), Some("22P05" | "22P02" | "22003")) {
            return invalid("value incompatible with SQL storage");
        }
        if db.is_check_violation() || db.is_foreign_key_violation() {
            return invalid("constraint violation");
        }
    }
    // Driver errors may include a DSN, payload or values from a unique index.
    JobLoomError::BackendUnavailable("SQL operation failed".into())
}

pub(super) fn commit_failure(err: sqlx::Error) -> JobLoomError {
    if let sqlx::Error::Database(db) = &err {
        // A SQLite WAL callback can surface an IO error after COMMIT has
        // already made the records durable. Never advertise a safe retry.
        if db
            .code()
            .and_then(|code| code.parse::<i32>().ok())
            .is_some_and(|code| code & 255 == 10)
        {
            return JobLoomError::OutcomeUnknown;
        }
        return failure(err);
    }
    JobLoomError::OutcomeUnknown
}

#[derive(Debug)]
pub(super) enum Arg {
    Text(Option<String>),
    Number(Option<i64>),
    Bool(bool),
    Time(Option<Time>),
    Json(Option<Value>),
}
impl From<&str> for Arg {
    fn from(value: &str) -> Self {
        Self::Text(Some(value.into()))
    }
}
impl From<String> for Arg {
    fn from(value: String) -> Self {
        Self::Text(Some(value))
    }
}
impl From<i64> for Arg {
    fn from(value: i64) -> Self {
        Self::Number(Some(value))
    }
}
impl From<Time> for Arg {
    fn from(value: Time) -> Self {
        Self::Time(Some(value))
    }
}

// A shared query uses numbered $n placeholders in both engines. PostgreSQL
// gets native JSONB and timestamptz; the SQLite file gets JSON text and ms.
macro_rules! bound {
    ($sql:expr, $args:expr, $time:expr, $json:expr) => {{
        let mut q = sqlx::query(AssertSqlSafe($sql));
        for arg in $args {
            q = match arg {
                Arg::Text(s) => q.bind(s),
                Arg::Number(n) => q.bind(n),
                Arg::Bool(b) => q.bind(b),
                Arg::Time(t) => q.bind(t.map($time)),
                Arg::Json(v) => q.bind(v.map($json)),
            };
        }
        q
    }};
}
#[cfg(feature = "sqlite")]
macro_rules! sqlite_query {
    ($sql:expr,$args:expr) => {
        bound!($sql, $args, |t| t.timestamp_millis(), |v| v.to_string())
    };
}
#[cfg(feature = "postgres")]
macro_rules! pg_query {
    ($sql:expr,$args:expr) => {
        bound!($sql, $args, std::convert::identity, sqlx::types::Json)
    };
}

fn corrupt() -> JobLoomError {
    JobLoomError::Internal("row incompatible with the v1 schema".into())
}

fn ordinal(name: &str) -> bool {
    matches!(
        name,
        "generation" | "attempt_no" | "fencing_token" | "terminal_generation"
    )
}

fn timestamp(name: &str) -> bool {
    name.ends_with("_at")
        || matches!(
            name,
            "locked_until"
                | "scheduled_for"
                | "last_scheduled_for"
                | "execution_deadline"
                | "cooldown_until"
        )
}

#[cfg(feature = "sqlite")]
fn sqlite_row(row: sqlx::sqlite::SqliteRow) -> Result<Value> {
    let mut fields = Map::new();
    for (i, col) in row.columns().iter().enumerate() {
        let k = col.name();
        let raw = row.try_get_raw(i).map_err(failure)?;
        let value = if raw.is_null() {
            Value::Null
        } else if timestamp(k) {
            let ms: i64 = row.try_get(i).map_err(failure)?;
            serde_json::to_value(Time::from_timestamp_millis(ms).ok_or_else(corrupt)?)?
        } else if ordinal(k) {
            Value::String(row.try_get::<i64, _>(i).map_err(failure)?.to_string())
        } else if matches!(
            k,
            "enabled" | "paused" | "allow_concurrent" | "deleted" | "retired_once"
        ) {
            Value::Bool(row.try_get::<i64, _>(i).map_err(failure)? != 0)
        } else if k.ends_with("_json") {
            serde_json::from_str(row.try_get::<&str, _>(i).map_err(failure)?)
                .map_err(|_| corrupt())?
        } else if raw.type_info().name() == "INTEGER" {
            Value::from(row.try_get::<i64, _>(i).map_err(failure)?)
        } else {
            Value::String(row.try_get(i).map_err(failure)?)
        };
        fields.insert(k.to_owned(), value);
    }
    Ok(Value::Object(fields))
}

#[cfg(feature = "postgres")]
fn pg_row(row: sqlx::postgres::PgRow) -> Result<Value> {
    let mut fields = Map::new();
    for (i, col) in row.columns().iter().enumerate() {
        let k = col.name();
        let raw = row.try_get_raw(i).map_err(failure)?;
        let value = if raw.is_null() {
            Value::Null
        } else if ordinal(k) {
            Value::String(row.try_get::<i64, _>(i).map_err(failure)?.to_string())
        } else if matches!(k, "target_json" | "on_finish_json") {
            serde_json::from_str(row.try_get::<&str, _>(i).map_err(failure)?)
                .map_err(|_| corrupt())?
        } else {
            match raw.type_info().name() {
                "TIMESTAMPTZ" => serde_json::to_value(row.try_get::<Time, _>(i).map_err(failure)?)?,
                "INT4" => Value::from(row.try_get::<i32, _>(i).map_err(failure)?),
                "INT8" => Value::from(row.try_get::<i64, _>(i).map_err(failure)?),
                "JSONB" => {
                    row.try_get::<sqlx::types::Json<Value>, _>(i)
                        .map_err(failure)?
                        .0
                }
                "BOOL" => Value::Bool(row.try_get(i).map_err(failure)?),
                "TEXT" | "VARCHAR" | "NAME" => Value::String(row.try_get(i).map_err(failure)?),
                _ => return Err(corrupt()),
            }
        };
        fields.insert(k.to_owned(), value);
    }
    Ok(Value::Object(fields))
}

// Only statically known record types may supply columns. Business JSON is
// always a nested bound value, never a source of column names.
pub(super) trait Record: Serialize + DeserializeOwned {
    const TABLE: &'static str;
}
impl Record for crate::QueuePause {
    const TABLE: &'static str = "queue_pauses";
}
impl Record for Job {
    const TABLE: &'static str = "jobs";
}
impl Record for Attempt {
    const TABLE: &'static str = "attempts";
}
impl Record for Run {
    const TABLE: &'static str = "runs";
}
impl Record for ScheduleState {
    const TABLE: &'static str = "schedules";
}
impl Record for ScheduleRun {
    const TABLE: &'static str = "schedule_runs";
}

fn field(k: &str, v: Value) -> Result<Arg> {
    // M9 private records are TEXT on both engines. The nested payload_json
    // remains a string so a different dispatcher cannot reformat the input.
    if matches!(k, "target_json" | "on_finish_json") {
        return Ok(Arg::Text((!v.is_null()).then(|| v.to_string())));
    }
    if k.ends_with("_json") {
        return Ok(Arg::Json(
            (k == "payload_json" || !v.is_null()).then_some(v),
        ));
    }
    if timestamp(k) {
        return Ok(Arg::Time(serde_json::from_value(v).map_err(|_| corrupt())?));
    }
    if ordinal(k) {
        return Ok(Arg::Number(Some(
            v.as_str()
                .and_then(|s| s.parse().ok())
                .ok_or_else(corrupt)?,
        )));
    }
    match v {
        Value::String(s) => Ok(s.into()),
        Value::Bool(b) => Ok(Arg::Bool(b)),
        Value::Number(n) => Ok(n.as_i64().ok_or_else(corrupt)?.into()),
        Value::Null
            if matches!(
                k,
                "last_duration_ms"
                    | "duration_ms"
                    | "interval_seconds"
                    | "max_concurrency"
                    | "min_interval_ms"
                    | "execution_timeout_ms"
            ) =>
        {
            Ok(Arg::Number(None))
        }
        Value::Null => Ok(Arg::Text(None)),
        _ => Err(corrupt()),
    }
}

fn fields<T: Record>(row: &T) -> Result<Map<String, Value>> {
    match serde_json::to_value(row)? {
        Value::Object(fields) => Ok(fields),
        _ => Err(corrupt()),
    }
}

pub(super) fn push(args: &mut Vec<Arg>, val: impl Into<Arg>) -> String {
    args.push(val.into());
    format!("${}", args.len())
}

pub(super) fn placeholders<'a>(args: &mut Vec<Arg>, ids: impl Iterator<Item = &'a str>) -> String {
    ids.map(|id| push(args, id)).collect::<Vec<_>>().join(",")
}

impl Session<'_> {
    pub fn table(&self, suffix: &str) -> String {
        self.layout.names.table(suffix).expect("known v1 table")
    }

    pub fn lock(&self, skip: bool) -> &'static str {
        match (self.layout.pg, skip) {
            (false, _) => "",
            (true, false) => " FOR UPDATE",
            (true, true) => " FOR UPDATE SKIP LOCKED",
        }
    }

    pub fn by_id(&self) -> &'static str {
        if self.layout.pg { " COLLATE \"C\"" } else { "" }
    }

    pub async fn execute(&mut self, sql: String, args: Vec<Arg>) -> Result<u64> {
        #[cfg(test)]
        super::claim_tests::statement();
        let result = match &mut self.driver {
            #[cfg(feature = "sqlite")]
            Driver::Sqlite(conn) => sqlite_query!(sql, args)
                .execute(&mut **conn)
                .await
                .map_err(failure)?
                .rows_affected(),
            #[cfg(feature = "postgres")]
            Driver::Pg(conn) => pg_query!(sql, args)
                .execute(&mut **conn)
                .await
                .map_err(failure)?
                .rows_affected(),
        };
        Ok(result)
    }

    pub async fn query<T: DeserializeOwned>(
        &mut self,
        sql: String,
        args: Vec<Arg>,
    ) -> Result<Vec<T>> {
        #[cfg(test)]
        super::claim_tests::statement();
        let rows: Vec<Value> = match &mut self.driver {
            #[cfg(feature = "sqlite")]
            Driver::Sqlite(conn) => sqlite_query!(sql, args)
                .fetch_all(&mut **conn)
                .await
                .map_err(failure)?
                .into_iter()
                .map(sqlite_row)
                .collect::<Result<_>>()?,
            #[cfg(feature = "postgres")]
            Driver::Pg(conn) => pg_query!(sql, args)
                .fetch_all(&mut **conn)
                .await
                .map_err(failure)?
                .into_iter()
                .map(pg_row)
                .collect::<Result<_>>()?,
        };
        rows.into_iter()
            .map(|row| serde_json::from_value(row).map_err(|_| corrupt()))
            .collect()
    }

    pub async fn now(&mut self) -> Result<Time> {
        if !self.layout.pg {
            return Ok(millis(Utc::now()));
        }
        #[derive(serde::Deserialize)]
        struct Clock {
            ms: i64,
        }
        let sql = "SELECT floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint AS ms";
        let clock = self
            .query::<Clock>(sql.into(), vec![])
            .await?
            .pop()
            .ok_or_else(corrupt)?;
        Time::from_timestamp_millis(clock.ms).ok_or_else(corrupt)
    }

    pub async fn one<T: Record>(&mut self, id: &str, lock: bool) -> Result<T> {
        let sql = format!(
            "SELECT * FROM {} WHERE id=$1{}",
            self.table(T::TABLE),
            if lock { self.lock(false) } else { "" }
        );
        self.query(sql, vec![id.into()])
            .await?
            .pop()
            .ok_or_else(|| missing(id))
    }

    /// One SQL statement per bounded chunk of a strict atomic batch.
    pub async fn insert<T: Record>(&mut self, rows: &[T], ignore_conflict: bool) -> Result<u64> {
        self.insert_rows(rows, ignore_conflict, None).await
    }

    /// Bind the private JSON verbatim, never through a floating-point
    /// Value. A different SDK may have supplied exact decimal business data.
    pub async fn insert_target(&mut self, job: &Job, raw: &str, ignore: bool) -> Result<u64> {
        serde_json::from_str::<&serde_json::value::RawValue>(raw).map_err(|_| corrupt())?;
        self.insert_rows(std::slice::from_ref(job), ignore, Some(raw))
            .await
    }

    async fn insert_rows<T: Record>(
        &mut self,
        rows: &[T],
        ignore_conflict: bool,
        input: Option<&str>,
    ) -> Result<u64> {
        let mut count = 0;
        for chunk in rows.chunks(32) {
            let mut args = Vec::new();
            let mut values = Vec::with_capacity(chunk.len());
            let mut columns = String::new();
            for row in chunk {
                let data = fields(row)?;
                if columns.is_empty() {
                    columns = data
                        .keys()
                        .map(|k| format!("\"{k}\""))
                        .collect::<Vec<_>>()
                        .join(",");
                }
                let vars = data
                    .into_iter()
                    .map(|(k, v)| {
                        if k == "payload_json"
                            && let Some(raw) = input
                        {
                            let slot = push(&mut args, raw);
                            return Ok(if self.layout.pg {
                                format!("{slot}::text::jsonb")
                            } else {
                                slot
                            });
                        }
                        Ok(push(&mut args, field(&k, v)?))
                    })
                    .collect::<Result<Vec<String>>>()?;
                values.push(format!("({})", vars.join(",")));
            }
            let sql = format!(
                "INSERT INTO {} ({columns}) VALUES {}{}",
                self.table(T::TABLE),
                values.join(","),
                if ignore_conflict {
                    " ON CONFLICT DO NOTHING"
                } else {
                    ""
                }
            );
            count += self.execute(sql, args).await?;
        }
        Ok(count)
    }

    /// Update under a row lock. Immutable payload and membership never
    /// participate in an assignment, even for a large download job.
    pub async fn update<T: Record>(&mut self, row: &T) -> Result<()> {
        self.update_if(row, None).await
    }

    pub async fn update_if<T: Record>(&mut self, row: &T, owner: Option<&JobLease>) -> Result<()> {
        self.update_fields(row, owner, false).await
    }

    pub(super) async fn redefine(&mut self, row: &crate::ScheduleRecord) -> Result<()> {
        self.update_fields(row, None, true).await
    }

    async fn update_fields<T: Record>(
        &mut self,
        row: &T,
        owner: Option<&JobLease>,
        redefine: bool,
    ) -> Result<()> {
        let (mut sql, mut args) = self.update_query(row, redefine)?;
        if let Some(lease) = owner {
            let attempt = push(&mut args, lease.attempt_id.as_str());
            let token = push(&mut args, lease.fencing_token);
            let now = if self.layout.pg {
                "clock_timestamp()".into()
            } else {
                push(&mut args, millis(Utc::now()))
            };
            sql.push_str(&format!(" AND status='running' AND active_attempt_id={attempt} AND fencing_token={token} AND locked_until>{now}"));
        }
        if self.execute(sql, args).await? != 1 {
            return Err(owner.map_or_else(corrupt, |l| stale(&l.job_id)));
        }
        Ok(())
    }

    pub(super) fn update_query<T: Record>(
        &self,
        row: &T,
        redefine: bool,
    ) -> Result<(String, Vec<Arg>)> {
        let mut data = fields(row)?;
        // A lease, pause or delivery must not rewrite historical aliases.
        // Only an explicit definition change replaces the stored spelling.
        if !redefine {
            data.remove("timezone");
        }
        let id = data.remove("id").ok_or_else(corrupt)?;
        let mut args = vec![field("id", id)?];
        let mut assignments = Vec::new();
        for (k, v) in data {
            if matches!(
                k.as_str(),
                "payload_json"
                    | "metadata_json"
                    | "created_at"
                    | "queue"
                    | "task_type"
                    | "job_type"
                    | "run_id"
                    | "item_key"
                    | "dedup_key"
                    | "concurrency_key"
                    | "expires_at"
                    | "execution_timeout_ms"
                    | "execution_deadline"
                    | "submission_id"
                    | "trace_parent"
                    | "cache_key"
                    | "job_id"
                    | "schedule_id"
            ) {
                continue;
            }
            let arg = push(&mut args, field(&k, v)?);
            assignments.push(format!("\"{k}\"={arg}"));
        }
        let sql = format!(
            "UPDATE {} SET {} WHERE id=$1",
            self.table(T::TABLE),
            assignments.join(",")
        );
        Ok((sql, args))
    }
}
