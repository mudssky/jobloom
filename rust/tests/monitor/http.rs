use super::sample;
use bytes::Bytes;
use http::{Request, header};
use http_body_util::{BodyExt, Empty};
use hyper::{client, server};
use hyper_util::{rt::TokioIo, service::TowerToHyperService};
use jobloom::{
    ExecutionResult, JobLoom, JobLoomError, MemoryBackend, MonitorService, OpsService, Permission,
};
use std::net::Ipv4Addr;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;
use tokio::{
    net::{TcpListener, TcpStream},
    time::timeout,
};
use tower::ServiceExt;

const METRICS: &str = "/api/v1/metrics";
const EVENTS: &str = "/api/v1/events";

fn request(path: &str) -> Request<Empty<Bytes>> {
    Request::get(path)
        .header(header::HOST, "localhost")
        .body(Empty::new())
        .unwrap()
}

#[tokio::test]
async fn independent_read_grant_precedes_sampling_and_subscription() {
    let polls = Arc::new(AtomicUsize::new(0));
    let calls = polls.clone();
    let store = MemoryBackend::with_clock(move || {
        calls.fetch_add(1, Ordering::Relaxed);
        chrono::Utc::now()
    });
    let loom = JobLoom::with_backend("PRIVATE", Arc::new(store));
    let bare = MonitorService::new(loom.monitor())
        .with_subscriber_limit(1)
        .unwrap();
    assert!(bare.clone().with_subscriber_limit(0).is_err());
    let service = bare.clone().with_authorizer(|parts, requested| {
        assert_eq!(requested, Permission::Read);
        match parts.extensions.get::<Permission>() {
            None => Err(JobLoomError::Unauthorized),
            Some(Permission::Read) => Ok(()),
            Some(_) => Err(JobLoomError::Internal("PRIVATE driver diagnostic".into())),
        }
    });
    for path in [EVENTS, METRICS] {
        assert_eq!(
            OpsService::new(loom.clone())
                .oneshot(request(path))
                .await
                .unwrap()
                .status(),
            404
        );
        assert_eq!(
            bare.clone().oneshot(request(path)).await.unwrap().status(),
            403
        );
        let mut msg = request(path);
        msg.headers_mut()
            .insert(header::AUTHORIZATION, "unverified".parse().unwrap());
        let reply = service.clone().oneshot(msg).await.unwrap();
        assert_eq!(reply.status(), 401);
        assert_eq!(reply.headers()[header::WWW_AUTHENTICATE], "Bearer");
        let mut msg = request(path);
        msg.extensions_mut().insert(Permission::Control);
        let reply = service.clone().oneshot(msg).await.unwrap();
        assert_eq!(reply.status(), 403);
        assert_eq!(reply.headers()[header::CACHE_CONTROL], "no-store");
        assert!(
            !reply
                .headers()
                .contains_key(header::ACCESS_CONTROL_ALLOW_ORIGIN)
        );
        let body = reply.into_body().collect().await.unwrap().to_bytes();
        assert!(!String::from_utf8_lossy(&body).contains("PRIVATE"));
        let mut msg = request(&format!("{path}?token=unverified"));
        msg.extensions_mut().insert(Permission::Read);
        assert_eq!(service.clone().oneshot(msg).await.unwrap().status(), 400);
    }
    assert_eq!(polls.load(Ordering::Relaxed), 0);
    let mut msg = request(EVENTS);
    msg.extensions_mut().insert(Permission::Read);
    assert_eq!(service.clone().oneshot(msg).await.unwrap().status(), 200);
    assert_eq!(
        service
            .clone()
            .oneshot(request("/api/v1/health"))
            .await
            .unwrap()
            .status(),
        404
    );
    let msg = Request::post(EVENTS).body(()).unwrap();
    assert_eq!(service.oneshot(msg).await.unwrap().status(), 404);
}

#[tokio::test]
async fn slow_readers_are_isolated_and_every_body_releases_its_own_slot() {
    let loom = JobLoom::memory();
    let service = MonitorService::new(loom.monitor())
        .with_authorizer(|_, _| Ok(()))
        .with_subscriber_limit(2)
        .unwrap();
    let open = || service.clone().oneshot(request(EVENTS));
    let mut slow = open().await.unwrap().into_body();
    let mut fast = open().await.unwrap().into_body();
    let denied = open().await.unwrap();
    assert_eq!(denied.status(), 429);
    for body in [&mut fast, &mut slow] {
        assert_eq!(
            body.frame().await.unwrap().unwrap().into_data().unwrap(),
            ": ready\n\n"
        );
    }
    loom.register_job("PRIVATE", |_, _| async { ExecutionResult::completed(None) })
        .unwrap();
    let mut diagnostics = loom.observe();
    timeout(Duration::from_secs(3), async {
        for _ in 0..300 {
            loom.enqueue("PRIVATE", ()).unwrap().send().await.unwrap();
            loom.run_once("default", 1).await.unwrap();
            let frame = fast.frame().await.unwrap().unwrap().into_data().unwrap();
            assert_eq!(
                frame,
                "event: jobloom\ndata: {\"spec_version\":\"v1\",\"kind\":\"job_settled\"}\n\n"
            );
            assert!(diagnostics.recv().await.is_ok());
        }
    })
    .await
    .unwrap();
    assert!(slow.frame().await.is_none()); // lag closes just this cursor
    let unopened = open().await.unwrap();
    assert_eq!(unopened.status(), 200);
    drop(unopened);
    let mut waiting = open().await.unwrap().into_body();
    assert_eq!(
        waiting.frame().await.unwrap().unwrap().into_data().unwrap(),
        ": ready\n\n"
    );
    assert!(
        timeout(Duration::from_millis(20), waiting.frame())
            .await
            .is_err()
    );
    drop(waiting);
    assert_eq!(open().await.unwrap().status(), 200);
    assert!(
        loom.monitor()
            .metrics()
            .await
            .unwrap()
            .contains("jobloom_job_duration_seconds_count 300\n")
    );
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn storage_read_failure_is_a_safe_503_not_an_empty_scrape() {
    let backend = Arc::new(
        jobloom::SqliteBackend::connect(jobloom::SqliteConfig {
            dsn: "sqlite::memory:".into(),
            auto_migrate: true,
            ..Default::default()
        })
        .await
        .unwrap(),
    );
    let monitor = JobLoom::with_backend("PRIVATE", backend.clone()).monitor();
    backend.pool().close().await;
    let reply = MonitorService::new(monitor)
        .with_authorizer(|_, _| Ok(()))
        .oneshot(request(METRICS))
        .await
        .unwrap();
    assert_eq!(reply.status(), 503);
    let body = reply.into_body().collect().await.unwrap().to_bytes();
    let error = serde_json::from_slice::<serde_json::Value>(&body).unwrap();
    assert_eq!(
        error,
        serde_json::json!({"code":"backend_unavailable","message":"backend unavailable"})
    );
}

#[tokio::test]
async fn actual_tower_http_flushes_sanitized_frames_and_releases_on_disconnect() {
    timeout(Duration::from_secs(5), async {
        let loom = JobLoom::memory();
        loom.register_job("PRIVATE", |ctx, _| async move {
            ctx.report_phase("PRIVATE").await.unwrap();
            ExecutionResult::completed(Some(serde_json::json!("PRIVATE")))
        })
        .unwrap();
        let monitor = loom
            .monitor()
            .with_payload_redactor(|_| panic!("wire must never invoke filter"));
        let job = loom
            .enqueue("PRIVATE", "PRIVATE")
            .unwrap()
            .trace_parent("PRIVATE")
            .dedup_key("PRIVATE")
            .queue("PRIVATE")
            .send()
            .await
            .unwrap()
            .job;
        let socket = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let addr = socket.local_addr().unwrap();
        let peer = TcpStream::connect(addr).await.unwrap();
        let (accepted, remote) = socket.accept().await.unwrap();
        // Explicit test-only authorization based on the accepted socket, not
        // a client-controlled identity header or a query string.
        let service = MonitorService::new(monitor)
            .with_subscriber_limit(1)
            .unwrap()
            .with_authorizer(move |_, grant| {
                if remote.ip().is_loopback() && grant == Permission::Read {
                    Ok(())
                } else {
                    Err(JobLoomError::Forbidden)
                }
            });
        let tower = TowerToHyperService::new(service.clone());
        let server = tokio::spawn(async move {
            server::conn::http1::Builder::new()
                .serve_connection(TokioIo::new(accepted), tower)
                .await
        });
        let (mut client, connection) = client::conn::http1::handshake(TokioIo::new(peer))
            .await
            .unwrap();
        let transport = tokio::spawn(connection);
        let metrics = client.send_request(request(METRICS)).await.unwrap();
        assert_eq!(metrics.status(), 200);
        assert_eq!(
            metrics.headers()[header::CONTENT_TYPE],
            "text/plain; version=0.0.4; charset=utf-8"
        );
        let text = metrics.into_body().collect().await.unwrap().to_bytes();
        let data = std::str::from_utf8(&text).unwrap();
        assert!(data.contains("jobloom_queue_depth 1\n"));
        assert!(!data.contains(&job.id));
        sample("metrics.txt", &text);
        let events = client.send_request(request(EVENTS)).await.unwrap();
        assert_eq!(events.status(), 200);
        assert_eq!(
            events.headers()[header::CONTENT_TYPE],
            "text/event-stream; charset=utf-8"
        );
        let mut body = events.into_body();
        let ready = body.frame().await.unwrap().unwrap().into_data().unwrap();
        assert_eq!(ready, ": ready\n\n");
        loom.run_once("PRIVATE", 1).await.unwrap();
        let frame = body.frame().await.unwrap().unwrap().into_data().unwrap();
        assert_eq!(
            frame,
            "event: jobloom\ndata: {\"spec_version\":\"v1\",\"kind\":\"job_settled\"}\n\n"
        );
        sample("events.sse", &[ready, frame].concat());
        drop(body);
        drop(client);
        transport.abort();
        let _ = transport.await;
        // A peer disconnect may be reported as a Hyper connection error.
        let _ = server.await.unwrap();
        assert_eq!(
            service.oneshot(request(EVENTS)).await.unwrap().status(),
            200
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn non_job_events_invalidate_without_revealing_diagnostics() {
    let (loom, time) = super::clocked();
    let mut stream = MonitorService::new(loom.monitor())
        .with_authorizer(|_, _| Ok(()))
        .oneshot(request(EVENTS))
        .await
        .unwrap()
        .into_body();
    let _ = stream.frame().await;
    super::rescue_pair(&loom, &time).await;
    let mut def = jobloom::ScheduleDef::every("PRIVATE-tick", 3600);
    def.mode = jobloom::ScheduleMode::Leader;
    loom.register_schedule(def, || async { Err("PRIVATE error".into()) })
        .await
        .unwrap();
    loom.trigger_schedule_now("PRIVATE-tick").await.unwrap();
    let store = loom.backend().clone();
    loom.register_job("PRIVATE", move |_, job| {
        let store = store.clone();
        async move {
            store.cancel_job(&job.id).await.unwrap();
            ExecutionResult::completed(None)
        }
    })
    .unwrap();
    assert_eq!(
        loom.run_once("default", 1).await.unwrap_err().code(),
        "fencing_mismatch"
    );
    let stop = jobloom::CancellationToken::new();
    let trigger = stop.clone();
    let task = tokio::spawn(async move {
        loom.start_with(
            jobloom::RuntimeOptions {
                concurrency: 0,
                ..Default::default()
            },
            trigger,
        )
        .await
    });
    for kind in ["rescued", "schedule_settled", "error", "leadership"] {
        let frame = timeout(Duration::from_secs(2), stream.frame())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .into_data()
            .unwrap();
        assert_eq!(
            frame,
            format!("event: jobloom\ndata: {{\"spec_version\":\"v1\",\"kind\":\"{kind}\"}}\n\n")
        );
    }
    stop.cancel();
    task.await.unwrap().unwrap();
}
