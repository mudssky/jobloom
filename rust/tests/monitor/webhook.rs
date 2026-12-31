use super::{clocked, rescue_pair, sample};
use jobloom::{
    CancellationToken, DeliveryStatus, ExecutionResult, JobLoom, JobStatus, MemoryBackend,
    ScheduleDef, Webhook, WebhookOptions,
};
use serde_json::json;
use std::net::Ipv4Addr;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{sleep, timeout};

const DEADLINE: Duration = Duration::from_secs(3);

async fn listener() -> TcpListener {
    TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap()
}

fn hook(loom: &JobLoom, socket: &TcpListener, options: WebhookOptions) -> Webhook {
    let endpoint = format!("http://{}/alerts", socket.local_addr().unwrap());
    Webhook::new(loom.monitor(), &endpoint, options).unwrap()
}

async fn eventually(ready: impl Fn() -> bool) {
    timeout(DEADLINE, async {
        while !ready() {
            sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
}

// A real loopback receiver. Keep only the schema-checked JSON body for
// optional cross-language verification, never request headers or addresses.
async fn receive(socket: &TcpListener, kind: &str, count: usize) -> (TcpStream, Vec<u8>) {
    timeout(DEADLINE, async {
        let (mut peer, _) = socket.accept().await.unwrap();
        let mut buf = Vec::new();
        loop {
            assert!(buf.len() < 4096);
            assert_ne!(peer.read_buf(&mut buf).await.unwrap(), 0);
            let Some(split) = buf.windows(4).position(|w| w == b"\r\n\r\n") else {
                continue;
            };
            let headers = String::from_utf8_lossy(&buf[..split]).to_lowercase();
            assert!(headers.starts_with("post /alerts http/1.1"));
            assert!(headers.contains("content-type: application/json"));
            assert!(!headers.contains("authorization:") && !headers.contains("cookie:"));
            let len = headers
                .lines()
                .find_map(|s| s.strip_prefix("content-length: "))
                .unwrap()
                .parse::<usize>()
                .unwrap();
            let data = &buf[split + 4..];
            if data.len() < len {
                continue;
            }
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(data).unwrap(),
                json!({"kind":kind,"spec_version":"v1","count":count})
            );
            return (peer, data.to_vec());
        }
    })
    .await
    .unwrap()
}

async fn success(socket: &TcpListener, kind: &str, count: usize) -> Vec<u8> {
    let (mut peer, data) = receive(socket, kind, count).await;
    peer.write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    data
}

async fn dead(loom: &JobLoom) {
    let id = loom
        .enqueue("PRIVATE", "PRIVATE")
        .unwrap()
        .trace_parent("PRIVATE")
        .send()
        .await
        .unwrap()
        .job
        .id;
    assert_eq!(loom.run_once("default", 1).await.unwrap(), 1);
    assert_eq!(
        loom.backend().get_job(&id).await.unwrap().status,
        JobStatus::Dead
    );
}

fn register(loom: &JobLoom) {
    loom.register_job("PRIVATE", |_, _| async {
        ExecutionResult::failed("PRIVATE")
    })
    .unwrap();
}

fn start(
    hook: Webhook,
) -> (
    DeliveryStatus,
    CancellationToken,
    tokio::task::JoinHandle<()>,
) {
    let status = hook.status();
    let stop = CancellationToken::new();
    let task = tokio::spawn(hook.run(stop.clone()));
    (status, stop, task)
}

#[tokio::test]
async fn only_explicit_safe_targets_and_positive_bounds_are_accepted() {
    let app = JobLoom::memory();
    for url in [
        "http://localhost/",
        "http://example.org/",
        "http://127.1/",
        "http://2130706433/",
        "http://[::]/",
        "http://127.0.0.1@host/",
        "https://@example.org/",
        "https://name@example.org/",
        "https://example.org/?value=PRIVATE",
        "https://example.org/#PRIVATE",
        "https:///missing",
        "https://",
        "//example.org",
        "ftp://example.org/",
        "http://127.0.0.1\\@host/",
        "http://127.0.0.1/\n",
    ] {
        let err = Webhook::new(app.monitor(), url, WebhookOptions::default())
            .err()
            .unwrap();
        assert_eq!(err.code(), "invalid_argument");
        assert!(!err.to_string().contains(url));
    }
    for url in ["http://[::1]:8080/alerts", "https://example.org/alerts"] {
        assert!(Webhook::new(app.monitor(), url, WebhookOptions::default()).is_ok());
    }
    for invalid in [
        WebhookOptions {
            capacity: 0,
            ..Default::default()
        },
        WebhookOptions {
            timeout: Duration::ZERO,
            ..Default::default()
        },
        WebhookOptions {
            sample_interval: Duration::ZERO,
            ..Default::default()
        },
        WebhookOptions {
            schedule_failures: 0,
            ..Default::default()
        },
        WebhookOptions {
            rescue_spike: 0,
            ..Default::default()
        },
    ] {
        assert!(Webhook::new(app.monitor(), "https://example.org/", invalid).is_err());
    }
}

#[tokio::test]
async fn real_dead_rescue_and_sampled_failure_alerts_with_recovery_rearm() {
    let (loom, time) = clocked();
    register(&loom);
    let failing = Arc::new(AtomicBool::new(true));
    let flag = failing.clone();
    loom.register_schedule(ScheduleDef::every("nightly", 3600), move || {
        let fail = flag.load(Ordering::Relaxed);
        async move {
            if fail {
                Err("PRIVATE".into())
            } else {
                Ok(None)
            }
        }
    })
    .await
    .unwrap();
    let socket = listener().await;
    let options = WebhookOptions {
        sample_interval: Duration::from_millis(10),
        schedule_failures: 2,
        rescue_spike: 2,
        ..Default::default()
    };
    let (status, stop, task) = start(hook(&loom, &socket, options));
    dead(&loom).await;
    sample("alert.json", &success(&socket, "job_dead", 1).await);
    let trigger = || loom.trigger_schedule_now("nightly");
    trigger().await.unwrap();
    trigger().await.unwrap();
    success(&socket, "schedule_consecutive_failures", 2).await;
    eventually(|| status.delivered() == 2).await;
    // A continuing failure must not repeat once per tick.
    assert!(
        timeout(Duration::from_millis(50), socket.accept())
            .await
            .is_err()
    );
    failing.store(false, Ordering::Relaxed);
    trigger().await.unwrap();
    sleep(Duration::from_millis(50)).await;
    failing.store(true, Ordering::Relaxed);
    trigger().await.unwrap();
    trigger().await.unwrap();
    success(&socket, "schedule_consecutive_failures", 2).await;
    rescue_pair(&loom, &time).await;
    success(&socket, "lease_rescued_spike", 2).await;
    eventually(|| status.delivered() == 4).await;
    assert_eq!(
        status.failed() + status.sample_errors() + status.dropped(),
        0
    );
    stop.cancel();
    timeout(DEADLINE, task).await.unwrap().unwrap();
}

#[tokio::test]
async fn degraded_is_sampled_without_browser_and_redirects_are_not_followed() {
    let loom = JobLoom::with_backend(
        "PRIVATE",
        Arc::new(MemoryBackend::as_redis_fallback("PRIVATE")),
    );
    let socket = listener().await;
    let options = WebhookOptions {
        sample_interval: Duration::from_millis(5),
        ..Default::default()
    };
    let (status, stop, task) = start(hook(&loom, &socket, options));
    let (mut peer, _) = receive(&socket, "backend_degraded", 1).await;
    let redirect = format!(
        "HTTP/1.1 307 Temporary Redirect\r\nLocation: http://{}/forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        socket.local_addr().unwrap()
    );
    peer.write_all(redirect.as_bytes()).await.unwrap();
    eventually(|| status.failed() == 1).await;
    assert!(
        timeout(Duration::from_millis(60), socket.accept())
            .await
            .is_err()
    );
    assert_eq!(status.delivered(), 0);
    stop.cancel();
    task.await.unwrap();
}

#[tokio::test]
async fn transport_timeout_is_not_retried_or_reflected_to_handler() {
    let loom = JobLoom::memory();
    register(&loom);
    let socket = listener().await;
    let options = WebhookOptions {
        timeout: Duration::from_millis(200),
        ..Default::default()
    };
    let (status, stop, task) = start(hook(&loom, &socket, options));
    dead(&loom).await;
    let (_held, _) = receive(&socket, "job_dead", 1).await;
    eventually(|| status.failed() == 1).await;
    assert!(
        timeout(Duration::from_millis(60), socket.accept())
            .await
            .is_err()
    );
    assert_eq!(status.delivered(), 0);
    stop.cancel();
    task.await.unwrap();
}

#[tokio::test]
async fn overload_and_cancellation_do_not_wait_for_blocked_http() {
    let loom = JobLoom::memory();
    register(&loom);
    let socket = listener().await;
    let options = WebhookOptions {
        capacity: 1,
        timeout: Duration::from_secs(30),
        ..Default::default()
    };
    let (status, stop, task) = start(hook(&loom, &socket, options));
    dead(&loom).await;
    let (_held, _) = receive(&socket, "job_dead", 1).await;
    timeout(DEADLINE, async {
        for _ in 0..16 {
            dead(&loom).await;
        }
    })
    .await
    .unwrap();
    eventually(|| status.dropped() == 15).await;
    assert_eq!(status.missed_observations(), 0);
    assert!(
        timeout(Duration::from_millis(20), socket.accept())
            .await
            .is_err()
    );
    stop.cancel();
    timeout(Duration::from_secs(1), task)
        .await
        .unwrap()
        .unwrap();
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn failed_samples_are_not_evidence_of_recovery() {
    let backend = Arc::new(
        jobloom::SqliteBackend::connect(jobloom::SqliteConfig {
            dsn: "sqlite::memory:".into(),
            auto_migrate: true,
            ..Default::default()
        })
        .await
        .unwrap(),
    );
    let app = JobLoom::with_backend("PRIVATE", backend.clone());
    app.register_schedule(ScheduleDef::every("PRIVATE", 60), || async {
        Err("PRIVATE".into())
    })
    .await
    .unwrap();
    app.trigger_schedule_now("PRIVATE").await.unwrap();
    let socket = listener().await;
    let options = WebhookOptions {
        sample_interval: Duration::from_millis(10),
        schedule_failures: 1,
        ..Default::default()
    };
    let (status, stop, task) = start(hook(&app, &socket, options));
    success(&socket, "schedule_consecutive_failures", 1).await;
    eventually(|| status.delivered() == 1).await;
    // Remove the schedule inventory temporarily in this isolated SQLite
    // fixture. Restoring the same failed row must not emit a second alert.
    sqlx::query("ALTER TABLE jobloom_schedules RENAME TO offline_schedules")
        .execute(backend.pool())
        .await
        .unwrap();
    eventually(|| status.sample_errors() >= 2).await;
    sqlx::query("ALTER TABLE offline_schedules RENAME TO jobloom_schedules")
        .execute(backend.pool())
        .await
        .unwrap();
    assert_eq!(
        app.backend().list_schedules().await.unwrap()[0].consecutive_failures,
        1
    );
    assert!(
        timeout(Duration::from_millis(80), socket.accept())
            .await
            .is_err()
    );
    assert_eq!(status.failed(), 0);
    stop.cancel();
    task.await.unwrap();
}
