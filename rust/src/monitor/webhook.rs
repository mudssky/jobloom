//! One operator-approved destination; never constructed from a Job or request.
//! Best effort only: there is deliberately no durable outbox or automatic retry.

use std::net::{IpAddr, SocketAddr};
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use std::time::Duration;

use reqwest::{Client, Url};
use serde::Serialize;
use tokio::sync::{broadcast, mpsc};
use tokio::time::{MissedTickBehavior, interval, timeout};

use super::Monitor;
use crate::{CancellationToken, JobLoomError, JobStatus, Observation, Result, invalid};

/// Bounds for a single sequential, best-effort sender. Positive values are
/// required. The sample and event producers never wait for the sender.
#[derive(Clone, Copy, Debug)]
pub struct WebhookOptions {
    /// Maximum number of alerts waiting behind the one in flight (1..4096).
    pub capacity: usize,
    /// Deadline per delivery and per schedule sample (1 ms..60 seconds).
    pub timeout: Duration,
    /// Period between samples of health and schedule failures (1 ms..24 h).
    pub sample_interval: Duration,
    /// Alert once the largest consecutive-failure count reaches this value.
    pub schedule_failures: u32,
    /// Alert when a single pass rescues at least this many leases.
    pub rescue_spike: usize,
}

impl Default for WebhookOptions {
    fn default() -> Self {
        Self {
            capacity: 64,
            timeout: Duration::from_secs(5),
            sample_interval: Duration::from_secs(30),
            schedule_failures: 3,
            rescue_spike: 10,
        }
    }
}

impl WebhookOptions {
    fn validate(self) -> Result<()> {
        if !(1..=4096).contains(&self.capacity)
            || !(Duration::from_millis(1)..=Duration::from_secs(60)).contains(&self.timeout)
            || !(Duration::from_millis(1)..=Duration::from_secs(86400))
                .contains(&self.sample_interval)
            || self.schedule_failures == 0
            || self.rescue_spike == 0
        {
            return Err(invalid("invalid webhook limits or thresholds"));
        }
        Ok(())
    }
}

#[derive(Default)]
struct Counts {
    delivered: AtomicU64,
    failed: AtomicU64,
    dropped: AtomicU64,
    missed: AtomicU64,
    sample_errors: AtomicU64,
}

/// Live local delivery counters, safe to inspect without exposing a target,
/// response body, alert contents or an HTTP driver's error text.
#[derive(Clone)]
pub struct DeliveryStatus(Arc<Counts>);

impl DeliveryStatus {
    /// Successful 2xx responses.
    pub fn delivered(&self) -> u64 {
        self.0.delivered.load(Ordering::Relaxed)
    }

    /// Timed-out, rejected or otherwise unconfirmed delivery attempts.
    pub fn failed(&self) -> u64 {
        self.0.failed.load(Ordering::Relaxed)
    }

    /// Alerts not admitted because the delivery queue was full.
    pub fn dropped(&self) -> u64 {
        self.0.dropped.load(Ordering::Relaxed)
    }

    /// Local observations lost to broadcast lag (not necessarily alerts).
    pub fn missed_observations(&self) -> u64 {
        self.0.missed.load(Ordering::Relaxed)
    }

    /// Failed schedule inventory reads; these never indicate recovery.
    pub fn sample_errors(&self) -> u64 {
        self.0.sample_errors.load(Ordering::Relaxed)
    }
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum Kind {
    JobDead,
    LeaseRescuedSpike,
    ScheduleConsecutiveFailures,
    BackendDegraded,
}

#[derive(Serialize)]
struct Alert {
    spec_version: &'static str,
    kind: Kind,
    count: u64,
}

fn target(raw: &str) -> Result<Url> {
    let denied = || invalid("invalid webhook target");
    // Inspect raw authority too. URL parsers may erase empty userinfo and
    // normalize shortened, integer or octal hosts to a loopback address.
    let (_, rest) = raw.split_once("://").ok_or_else(denied)?;
    let authority = rest.split('/').next().ok_or_else(denied)?;
    if authority.is_empty()
        || authority.contains('@')
        || raw.contains(['?', '#', '\\'])
        || raw.chars().any(|ch| ch.is_whitespace() || ch.is_control())
    {
        return Err(denied());
    }
    let url = Url::parse(raw).map_err(|_| denied())?;
    if !url.has_host() || !url.username().is_empty() || url.password().is_some() {
        return Err(denied());
    }
    match url.scheme() {
        "https" => Ok(url),
        "http" => {
            let literal = authority
                .strip_prefix('[')
                .and_then(|value| value.strip_suffix(']'))
                .unwrap_or(authority);
            let ip = literal
                .parse::<IpAddr>()
                .or_else(|_| authority.parse::<SocketAddr>().map(|addr| addr.ip()))
                .map_err(|_| denied())?;
            if ip.is_loopback() {
                Ok(url)
            } else {
                Err(denied())
            }
        }
        _ => Err(denied()),
    }
}

/// A fixed-target outbound monitor. Construction only validates configuration;
/// the host must supervise [Webhook::run] and enforce its own egress policy.
#[must_use]
pub struct Webhook {
    monitor: Monitor,
    client: Client,
    target: Url,
    options: WebhookOptions,
    status: DeliveryStatus,
}

impl Webhook {
    /// Accept HTTPS or HTTP to a literal loopback IP. Userinfo, query,
    /// fragments, automatic proxy discovery, retries and redirects are forbidden.
    pub fn new(monitor: Monitor, endpoint: &str, options: WebhookOptions) -> Result<Self> {
        options.validate()?;
        let target = target(endpoint)?;
        let client = Client::builder()
            .no_proxy()
            .referer(false)
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .timeout(options.timeout)
            .pool_max_idle_per_host(0)
            .build()
            .map_err(|_| JobLoomError::Internal("webhook client unavailable".into()))?;
        Ok(Self {
            monitor,
            target,
            client,
            options,
            status: DeliveryStatus(Arc::default()),
        })
    }

    /// Retain a safe status handle before moving the sender into its run loop.
    pub fn status(&self) -> DeliveryStatus {
        self.status.clone()
    }

    /// Start an independent subscription immediately. The returned future
    /// must be polled. Cancelling the token or dropping the future abandons
    /// queued work and the in-flight request without detached relay tasks.
    pub fn run(self, stop: CancellationToken) -> impl Future<Output = ()> + Send {
        let events = self.monitor.loom.observe();
        async move {
            let (tx, rx) = mpsc::channel(self.options.capacity);
            tokio::select! {
                biased;
                () = stop.cancelled() => {}
                () = self.capture(events, &tx) => {}
                () = self.sample(&tx) => {}
                () = self.deliver(rx) => {}
            }
        }
    }

    fn offer(&self, tx: &mpsc::Sender<Alert>, kind: Kind, count: u64) {
        let alert = Alert {
            spec_version: "v1",
            kind,
            count,
        };
        if tx.try_send(alert).is_err() {
            self.status.0.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }

    async fn capture(
        &self,
        mut events: broadcast::Receiver<Observation>,
        tx: &mpsc::Sender<Alert>,
    ) {
        loop {
            match events.recv().await {
                Ok(Observation::Settled {
                    status: JobStatus::Dead,
                    ..
                }) => self.offer(tx, Kind::JobDead, 1),
                Ok(Observation::Rescued { jobs, schedules }) => {
                    let count = jobs.saturating_add(schedules);
                    if count >= self.options.rescue_spike {
                        self.offer(tx, Kind::LeaseRescuedSpike, count as u64);
                    }
                }
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    self.status.0.missed.fetch_add(n, Ordering::Relaxed);
                }
                Err(broadcast::error::RecvError::Closed) => return,
                _ => {}
            }
        }
    }

    async fn sample(&self, tx: &mpsc::Sender<Alert>) {
        let mut tick = interval(self.options.sample_interval);
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let (mut degraded, mut failing) = (false, false);
        loop {
            tick.tick().await;
            let loom = &self.monitor.loom;
            let unhealthy = loom.health().degraded;
            // Even when the store cannot answer, a degraded snapshot is
            // positive evidence. A failed read must never rearm either edge.
            if unhealthy && !degraded {
                self.offer(tx, Kind::BackendDegraded, 1);
                degraded = true;
            }
            let Ok(Ok(rows)) = timeout(self.options.timeout, loom.backend().list_schedules()).await
            else {
                self.status.0.sample_errors.fetch_add(1, Ordering::Relaxed);
                continue;
            };
            degraded = unhealthy;
            let max = rows
                .iter()
                .map(|s| s.consecutive_failures)
                .max()
                .unwrap_or(0);
            let above = max >= self.options.schedule_failures;
            if above && !failing {
                self.offer(tx, Kind::ScheduleConsecutiveFailures, u64::from(max));
            }
            failing = above;
        }
    }

    async fn deliver(&self, mut queue: mpsc::Receiver<Alert>) {
        while let Some(alert) = queue.recv().await {
            let response = self
                .client
                .post(self.target.clone())
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(serde_json::to_vec(&alert).expect("fixed alert schema"))
                .send()
                .await;
            let counter = if response.is_ok_and(|r| r.status().is_success()) {
                &self.status.0.delivered
            } else {
                &self.status.0.failed
            };
            counter.fetch_add(1, Ordering::Relaxed);
        }
    }
}
