//! Separate, authenticated read-only extension of Ops. Do not add these
//! endpoints to OpsService or inherit that adapter's trusted-local default.

use std::convert::Infallible;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use futures_util::stream;
use http::{Method, Request, Response, StatusCode, header, request::Parts};
use http_body::Frame;
use http_body_util::{BodyExt, Full, StreamBody, combinators::UnsyncBoxBody};
use tokio::sync::Semaphore;
use tokio::time::timeout;
use tower::Service;

use super::{Authorizer, Permission, view};
use crate::{BoxFuture, JobLoomError, Monitor, Observation, Result, invalid};

type Body = UnsyncBoxBody<Bytes, Infallible>;

/// Optional metrics and SSE service. No reads are allowed without an explicit
/// authorizer. Cloned services share a subscriber budget (32 by default).
#[derive(Clone)]
#[must_use]
pub struct MonitorService {
    monitor: Monitor,
    authorize: Option<Arc<Authorizer>>,
    slots: Arc<Semaphore>,
}

impl MonitorService {
    /// Create an unmounted, deny-by-default service over an enabled monitor.
    pub fn new(monitor: Monitor) -> Self {
        Self {
            monitor,
            authorize: None,
            slots: Arc::new(Semaphore::new(32)),
        }
    }

    /// Require an explicit host decision for ops:read before sampling the
    /// backend or allocating a subscriber. Asynchronous authentication can
    /// be handled upstream by inserting a verified principal into extensions.
    pub fn with_authorizer(
        mut self,
        authorize: impl Fn(&Parts, Permission) -> Result<()> + Send + Sync + 'static,
    ) -> Self {
        self.authorize = Some(Arc::new(authorize));
        self
    }

    /// Configure a new shared budget of 1..4096 concurrent SSE readers.
    pub fn with_subscriber_limit(mut self, limit: usize) -> Result<Self> {
        if !(1..=4096).contains(&limit) {
            return Err(invalid("subscriber limit must be 1..4096"));
        }
        self.slots = Arc::new(Semaphore::new(limit));
        Ok(self)
    }

    /// Dispatch a request after any host mount prefix has been stripped.
    pub async fn handle<B>(&self, request: Request<B>) -> Response<Body> {
        let (parts, _) = request.into_parts();
        let (status, media, body) = match self.dispatch(&parts).await {
            Ok((media, body)) => (StatusCode::OK, media, body),
            Err(error) => {
                let (status, problem) = view::problem(&error);
                (
                    status,
                    "application/json; charset=utf-8",
                    fixed(problem.to_string()),
                )
            }
        };
        let mut response = Response::builder()
            .status(status)
            .header(header::CONTENT_TYPE, media)
            .header(header::CACHE_CONTROL, "no-store")
            .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff");
        if status == StatusCode::UNAUTHORIZED {
            response = response.header(header::WWW_AUTHENTICATE, "Bearer");
        }
        response.body(body).expect("static monitor headers")
    }

    async fn dispatch(&self, parts: &Parts) -> Result<(&'static str, Body)> {
        let route = parts.uri.path();
        if parts.method != Method::GET || !matches!(route, "/api/v1/metrics" | "/api/v1/events") {
            return Err(JobLoomError::NotFound("monitor".into()));
        }
        let authorize = self.authorize.as_ref().ok_or(JobLoomError::Forbidden)?;
        authorize(parts, Permission::Read).map_err(|e| match e {
            JobLoomError::Unauthorized => e,
            _ => JobLoomError::Forbidden,
        })?;
        if parts.uri.query().is_some() {
            return Err(invalid("monitor endpoints do not accept query parameters"));
        }
        if route == "/api/v1/metrics" {
            return Ok((
                "text/plain; version=0.0.4; charset=utf-8",
                fixed(self.monitor.metrics().await?),
            ));
        }
        Ok(("text/event-stream; charset=utf-8", self.events()?))
    }

    fn events(&self) -> Result<Body> {
        let slot = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| JobLoomError::RateLimited("monitor".into()))?;
        // The HTTP body, not a spawned forwarding task, owns both the permit
        // and its own cursor into the bounded runtime broadcast ring. Lag
        // disconnects this reader. Dropping even an unpolled body frees it.
        let state = (true, self.monitor.loom.observe(), slot);
        let frames = stream::unfold(state, |(initial, mut rx, slot)| async move {
            let bytes = if initial {
                Bytes::from_static(b": ready\n\n")
            } else {
                match timeout(Duration::from_secs(15), rx.recv()).await {
                    Ok(Ok(event)) => invalidation(event),
                    Ok(Err(_)) => return None,
                    Err(_) => Bytes::from_static(b": alive\n\n"),
                }
            };
            Some((Ok(Frame::data(bytes)), (false, rx, slot)))
        });
        Ok(StreamBody::new(frames).boxed_unsync())
    }
}

fn fixed(data: String) -> Body {
    Full::new(Bytes::from(data)).boxed_unsync()
}

// The entire wire shape is fixed. Never serialize the local Observation or
// interpolate queue names, status strings, errors, IDs or trace information.
fn invalidation(event: Observation) -> Bytes {
    let kind = match event {
        Observation::Settled { .. } => "job_settled",
        Observation::ScheduleSettled(_) => "schedule_settled",
        Observation::Rescued { .. } => "rescued",
        Observation::Leadership(_) => "leadership",
        Observation::Error { .. } => "error",
    };
    Bytes::from(format!(
        "event: jobloom\ndata: {{\"spec_version\":\"v1\",\"kind\":\"{kind}\"}}\n\n"
    ))
}

impl<B: Send + 'static> Service<Request<B>> for MonitorService {
    type Response = Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<'static, std::result::Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request<B>) -> Self::Future {
        let service = self.clone();
        Box::pin(async move { Ok(service.handle(request).await) })
    }
}
