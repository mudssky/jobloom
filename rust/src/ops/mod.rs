//! Framework-independent v1 Ops API, defaulting to a trusted read-only mount.
//!
//! The host owns authentication and URL mounting. [OpsService] implements
//! `tower::Service` directly. Strip the host prefix before dispatch and supply
//! a validated identity in request extensions or via [OpsService::with_authorizer].
//! Control and replay are denied unless the host also opts into writes.

mod dispatch;
mod monitor;
pub use monitor::MonitorService;
mod request;
mod view;

use std::collections::HashSet;
use std::convert::Infallible;
use std::sync::Arc;
use std::task::{Context, Poll};

use bytes::Bytes;
use http::{Request, Response, StatusCode, header, request::Parts};
use http_body_util::{BodyExt, Full, Limited};
use serde_json::{Value, json};
use tower::Service;

use crate::backend::invalid;
use crate::{BoxFuture, HealthSnapshot, JobLoom, JobLoomError, OpsReader, Result};
use request::{Route, decode_id};

/// Independent capabilities granted by the host, not an ordering of roles.
#[derive(Debug, Copy, Clone, Eq, PartialEq, Hash)]
pub enum Permission {
    /// Inspect a service, its counts and retained history.
    Read,
    /// Pause, resume, cancel or trigger a manual execution.
    Control,
    /// Requeue dead work, clone a Run or create a failed-item child.
    Replay,
    /// Settle expired waiting work without deleting any history.
    Maintenance,
    /// Mutate or manually deliver approved Enqueue targets only.
    Dispatch,
}

impl Permission {
    /// Stable permission name from the OpenAPI x-permission entry.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Read => "ops:read",
            Self::Control => "ops:control",
            Self::Replay => "ops:replay",
            Self::Maintenance => "ops:maintenance",
            Self::Dispatch => "ops:dispatch",
        }
    }
}

type Authorizer = dyn Fn(&Parts, Permission) -> Result<()> + Send + Sync;
type BodyError = Box<dyn std::error::Error + Send + Sync>;

/// Cloneable HTTP/Tower adapter. Reads require no business handlers. Client
/// errors and all responses are safe DTOs, including partial batch failures.
#[derive(Clone)]
#[must_use]
pub struct OpsService {
    reader: Arc<dyn OpsReader>,
    health: Arc<dyn Fn() -> HealthSnapshot + Send + Sync>,
    controller: Option<Arc<JobLoom>>,
    writes: bool,
    authorize: Option<Arc<Authorizer>>,
    labels: Arc<HashSet<String>>,
}

impl OpsService {
    /// Mount a Loom read-only by default. Opt into mutations separately.
    pub fn new(loom: JobLoom) -> Self {
        let loom = Arc::new(loom);
        let snapshot = loom.clone();
        let mut service = Self::read_only(loom.backend().clone(), move || snapshot.health());
        service.controller = Some(loom);
        service
    }

    /// Mount only a data reader and health supplier. No option can turn
    /// this into a controller; useful for a direct read-only DB connection.
    pub fn read_only(
        reader: Arc<dyn OpsReader>,
        health: impl Fn() -> HealthSnapshot + Send + Sync + 'static,
    ) -> Self {
        Self {
            reader,
            health: Arc::new(health),
            controller: None,
            writes: false,
            authorize: None,
            labels: Arc::default(),
        }
    }

    /// Enable write routes only with a controller and an explicit authorizer.
    pub fn with_writes(mut self) -> Self {
        self.writes = true;
        self
    }

    /// Check a request before storage access, including GETs. Use an upstream
    /// authentication layer for asynchronous checks and pass its verified
    /// principal in Parts::extensions. Unauthorized produces a Bearer
    /// challenge; all other authorization failures are denied without detail.
    pub fn with_authorizer(
        mut self,
        authorize: impl Fn(&Parts, Permission) -> Result<()> + Send + Sync + 'static,
    ) -> Self {
        self.authorize = Some(Arc::new(authorize));
        self
    }

    /// Permit only these reviewed phase and error labels in public views.
    /// Unknown labels and all free-form diagnostics remain private.
    pub fn with_public_labels(
        mut self,
        labels: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        self.labels = Arc::new(
            labels
                .into_iter()
                .map(Into::into)
                .filter(|s| crate::types::validate_phase(s).is_ok())
                .collect(),
        );
        self
    }

    fn check(&self, parts: &Parts, permission: Permission) -> Result<()> {
        if permission != Permission::Read
            && !(self.writes && self.controller.is_some() && self.authorize.is_some())
        {
            return Err(JobLoomError::Forbidden);
        }
        if let Some(authorize) = &self.authorize {
            authorize(parts, permission).map_err(|e| match e {
                JobLoomError::Unauthorized => e,
                _ => JobLoomError::Forbidden,
            })?;
        }
        Ok(())
    }

    /// Handle one HTTP request without a framework. For the streaming Tower
    /// interface use the same instance as a Service. All errors are JSON.
    pub async fn handle<B>(&self, req: Request<B>) -> Response<Full<Bytes>>
    where
        B: BodyExt<Data = Bytes> + Send,
        B::Error: Into<BodyError>,
    {
        let (status, body) = self
            .dispatch(req)
            .await
            .unwrap_or_else(|e| view::problem(&e));
        let mut builder = Response::builder()
            .status(status)
            .header(header::CONTENT_TYPE, "application/json; charset=utf-8")
            .header(header::CACHE_CONTROL, "no-store")
            .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff");
        if status == StatusCode::UNAUTHORIZED {
            builder = builder.header(header::WWW_AUTHENTICATE, "Bearer");
        }
        builder
            .body(Full::new(Bytes::from(body.to_string())))
            .expect("static Ops response headers")
    }

    async fn dispatch<B>(&self, req: Request<B>) -> Result<(StatusCode, Value)>
    where
        B: BodyExt<Data = Bytes> + Send,
        B::Error: Into<BodyError>,
    {
        let (parts, body) = req.into_parts();
        let uri = &parts.uri;
        let route = Route::parse(&parts.method, uri)?;
        self.check(&parts, route.permission())?;
        if matches!(
            route,
            Route::Health
                | Route::Stats
                | Route::Schedules
                | Route::Finishes(_)
                | Route::Steps(_)
                | Route::Declare
                | Route::SetPaused
                | Route::Unregister
                | Route::Dispatch
                | Route::ConfigSchemas
                | Route::UpsertConfig
                | Route::DeleteConfig
                | Route::PauseClaims
                | Route::ResumeClaims
                | Route::Replay
                | Route::Expire
        ) && uri.query().is_some_and(|query| !query.is_empty())
        {
            return Err(invalid("unexpected query"));
        }
        let value = match route {
            Route::Health => view::health((self.health)()),
            Route::Stats => {
                let rows = self.reader.queue_stats().await?;
                json!({"queues":rows.iter().map(view::stats).collect::<Vec<_>>()})
            }
            Route::Schedules => {
                let rows = self.reader.list_schedules().await?;
                json!({"schedules":rows.iter().map(view::schedule).collect::<Vec<_>>()})
            }
            Route::Definitions => {
                let id = request::definition_id(uri)?;
                let reader = self
                    .reader
                    .dispatch_reader()
                    .ok_or_else(crate::dispatch::unsupported)?;
                let rows = reader.list_schedule_definitions(id.as_deref()).await?;
                crate::dispatch::check_definitions(&rows, id.as_deref())?;
                json!({"definitions":rows})
            }
            Route::Deliveries(parent) => {
                let page = request::history(uri)?;
                let id = decode_id(parent)?;
                let reader = self
                    .reader
                    .dispatch_reader()
                    .ok_or_else(crate::dispatch::unsupported)?;
                let rows = reader.list_schedule_deliveries(&id, page.clone()).await?;
                crate::dispatch::check_deliveries(&rows, &id, &page)?;
                view::page(
                    "deliveries",
                    page.limit,
                    &rows,
                    |r| (r.started_at, &r.id),
                    |row| json!(row),
                )
            }
            Route::Finishes(parent) => {
                let id = decode_id(parent)?;
                let reader = self
                    .reader
                    .run_finish_store()
                    .ok_or_else(crate::dispatch::unsupported)?;
                let history = reader.list_run_finishes(&id).await?;
                history.check(&id)?;
                json!(history)
            }
            Route::Workers => {
                let filters = request::workers(uri)?;
                let rows = self.reader.list_workers(filters).await?;
                json!({"workers":rows.iter().map(view::worker).collect::<Vec<_>>()})
            }
            Route::Configs => {
                let filters = request::configs(uri)?;
                let rows = self.reader.list_configs(filters).await?;
                json!({"configs":rows.iter().map(view::config).collect::<Vec<_>>()})
            }
            Route::ConfigSchemas => {
                let mut by_ns: std::collections::BTreeMap<String, crate::ConfigSchema> = self
                    .reader
                    .list_config_schemas()
                    .await?
                    .into_iter()
                    .map(|s| (s.namespace.clone(), s))
                    .collect();
                by_ns.insert(
                    crate::RUNTIME_NAMESPACE.to_owned(),
                    crate::builtin_runtime_config_schema(),
                );
                let schemas: Vec<_> = by_ns.values().map(view::config_schema).collect();
                json!({"schemas": schemas})
            }
            Route::Pauses => {
                let filters = request::pauses(uri)?;
                let fetch = filters.page.limit;
                let rows = self.reader.list_queue_pauses(filters).await?;
                view::page(
                    "pauses",
                    fetch,
                    &rows,
                    |p| (p.paused_at, &p.id),
                    view::pause,
                )
            }
            Route::Dead => {
                let filters = request::dead(uri, &self.labels)?;
                let fetch = filters.page.limit;
                let rows = self.reader.preview_dead_jobs(filters).await?;
                if rows.iter().any(|j| {
                    j.finished_at.is_none()
                        || j.run_id.is_some()
                        || j.status != crate::JobStatus::Dead
                }) {
                    return Err(JobLoomError::Internal("invalid dead-letter page".into()));
                }
                view::page(
                    "jobs",
                    fetch,
                    &rows,
                    |j| (j.finished_at.expect("checked death"), &j.id),
                    |j| self.dead(j),
                )
            }
            Route::Jobs => {
                let filters = request::jobs(uri)?;
                let fetch = filters.page.limit;
                let rows = self.reader.list_jobs(filters).await?;
                view::page(
                    "jobs",
                    fetch,
                    &rows,
                    |j| (j.created_at, &j.id),
                    |j| self.job(j),
                )
            }
            Route::Runs => {
                let filters = request::runs(uri)?;
                let fetch = filters.page.limit;
                let rows = self.reader.list_runs(filters).await?;
                view::page("runs", fetch, &rows, |r| (r.created_at, &r.id), view::run)
            }
            Route::Steps(parent) => {
                let id = decode_id(parent)?;
                let mut timeline = self.reader.list_job_steps(&id).await?;
                timeline.check(&id)?;
                for step in &mut timeline.steps {
                    step.label = step
                        .label
                        .take()
                        .filter(|label| self.labels.contains(label));
                }
                json!(timeline)
            }
            Route::Attempts(id) => {
                let page = request::history(uri)?;
                let fetch = page.limit;
                let rows = self.reader.list_attempts(&decode_id(id)?, page).await?;
                view::page(
                    "attempts",
                    fetch,
                    &rows,
                    |a| (a.started_at, &a.id),
                    |a| self.attempt(a),
                )
            }
            Route::History(id) => {
                let page = request::history(uri)?;
                let fetch = page.limit;
                let rows = self
                    .reader
                    .list_schedule_runs(&decode_id(id)?, page)
                    .await?;
                view::page(
                    "runs",
                    fetch,
                    &rows,
                    |r| (r.started_at, &r.id),
                    view::execution,
                )
            }
            route => {
                let controller = self.controller.as_ref().ok_or(JobLoomError::Forbidden)?;
                let has_json_body = matches!(
                    route,
                    Route::RetryBatch
                        | Route::UpsertConfig
                        | Route::DeleteConfig
                        | Route::PauseClaims
                        | Route::ResumeClaims
                        | Route::Replay
                        | Route::Expire
                        | Route::Declare
                        | Route::SetPaused
                        | Route::Unregister
                        | Route::Dispatch
                );
                if has_json_body && let Some(ty) = parts.headers.get(header::CONTENT_TYPE) {
                    let ty = ty.to_str().map_err(|_| invalid("invalid content type"))?;
                    if !ty
                        .split(';')
                        .next()
                        .unwrap_or_default()
                        .trim()
                        .eq_ignore_ascii_case("application/json")
                    {
                        return Err(invalid("invalid content type"));
                    }
                }
                // Bound the entire stream rather than trusting Content-Length.
                let raw = Limited::new(body, if has_json_body { 64 * 1024 } else { 0 })
                    .collect()
                    .await
                    .map_err(|_| invalid("invalid request body"))?
                    .to_bytes();
                return self.mutate(controller, route, &raw).await;
            }
        };
        Ok((StatusCode::OK, value))
    }

    async fn mutate(
        &self,
        controller: &JobLoom,
        route: Route<'_>,
        body: &[u8],
    ) -> Result<(StatusCode, Value)> {
        let store = controller.backend();
        let data = match route {
            Route::Declare => {
                let (def, target, revision) = dispatch::declaration(body)?;
                json!(controller.declare(def, target, revision, true).await?)
            }
            Route::SetPaused => {
                let cmd = dispatch::command(body, true, false)?;
                json!(
                    controller
                        .set_schedule_paused(
                            &cmd.id,
                            cmd.expected_revision,
                            cmd.paused.expect("validated")
                        )
                        .await?
                )
            }
            Route::Unregister => {
                let cmd = dispatch::command(body, false, false)?;
                json!(
                    controller
                        .retire(&cmd.id, cmd.expected_revision, true)
                        .await?
                )
            }
            Route::Dispatch => {
                let cmd = dispatch::command(body, false, true)?;
                json!(
                    controller
                        .dispatch_schedule_now(
                            &cmd.id,
                            cmd.expected_revision,
                            cmd.request_id.as_deref().expect("validated")
                        )
                        .await?
                )
            }
            Route::RunNow(id) => {
                let running = controller.accept_schedule_now(&decode_id(id)?).await?;
                return Ok((StatusCode::ACCEPTED, view::execution(&running)));
            }
            Route::PauseSchedule(id) => {
                view::schedule(&store.pause_schedule(&decode_id(id)?).await?)
            }
            Route::ResumeSchedule(id) => {
                view::schedule(&store.resume_schedule(&decode_id(id)?).await?)
            }
            Route::PauseRun(id) => view::run(&store.pause_run(&decode_id(id)?).await?),
            Route::ResumeRun(id) => view::run(&store.resume_run(&decode_id(id)?).await?),
            Route::CancelRun(id) => view::run(&store.cancel_run(&decode_id(id)?).await?),
            Route::RerunFailed(id) => {
                let run = store
                    .rerun_failed(&decode_id(id)?, Some("api rerun-failed".into()))
                    .await?;
                return Ok((StatusCode::CREATED, view::run(&run)));
            }
            Route::CloneRun(id) => {
                let run = store
                    .clone_run(&decode_id(id)?, Some("api clone".into()))
                    .await?;
                return Ok((StatusCode::CREATED, view::run(&run)));
            }
            Route::RetryJob(id) => self.job(&store.retry_dead_job(&decode_id(id)?).await?),
            Route::CancelJob(id) => self.job(&store.cancel_job(&decode_id(id)?).await?),
            Route::UpsertConfig => {
                let req = request::upsert_config(body)?;
                let entry = controller.upsert_config(req).await?;
                view::config(&entry)
            }
            Route::DeleteConfig => {
                let req = request::delete_config(body)?;
                let deleted = controller
                    .delete_config(
                        req.scope_type,
                        &req.scope_id,
                        req.namespace.as_deref().unwrap_or(crate::RUNTIME_NAMESPACE),
                    )
                    .await?;
                json!({"deleted": deleted})
            }
            Route::PauseClaims | Route::ResumeClaims => {
                let (queue, kind) = request::pause_target(body)?;
                let result = match (route, kind) {
                    (Route::PauseClaims, Some(kind)) => {
                        controller.pause_job_type(&queue, &kind).await?
                    }
                    (Route::PauseClaims, None) => controller.pause_queue(&queue).await?,
                    (_, Some(kind)) => controller.resume_job_type(&queue, &kind).await?,
                    (_, None) => controller.resume_queue(&queue).await?,
                };
                view::pause_state(&result)
            }
            Route::Replay => {
                let (targets, rate) = request::replay(body)?;
                let outcomes = controller.replay_dead_jobs(targets, rate).await?;
                let results = outcomes
                    .into_iter()
                    .map(|entry| view::retry_result(entry.id, entry.result))
                    .collect::<Vec<_>>();
                json!({"results":results})
            }
            Route::Expire => {
                let expired = controller.expire_jobs(request::expiry_limit(body)?).await?;
                json!({"expired":expired})
            }
            Route::RetryBatch => {
                // Preflight the entire selection, then commit independently
                // and return exactly one result per original ID in input order.
                let ids = request::batch_ids(body)?;
                let mut results = Vec::with_capacity(ids.len());
                for id in ids {
                    let outcome = store.retry_dead_job(&id).await.map(|_| ());
                    results.push(view::retry_result(id, outcome));
                }
                json!({"results":results})
            }
            _ => return Err(JobLoomError::Forbidden),
        };
        Ok((StatusCode::OK, data))
    }

    /// Forward all API paths to the same Tower service. Use Router::nest
    /// when embedding under a prefix; the core library never depends on Axum.
    #[cfg(feature = "axum")]
    pub fn into_router(self) -> axum::Router {
        axum::Router::new().fallback_service(self)
    }
}

impl<B> Service<Request<B>> for OpsService
where
    B: BodyExt<Data = Bytes> + Send + 'static,
    B::Error: Into<BodyError>,
{
    type Response = Response<Full<Bytes>>;
    type Error = Infallible;
    type Future = BoxFuture<'static, std::result::Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: Request<B>) -> Self::Future {
        let service = self.clone();
        Box::pin(async move { Ok(service.handle(req).await) })
    }
}
