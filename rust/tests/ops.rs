#![cfg(feature = "http-service")]

use std::sync::Arc;
use std::time::Duration;

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::{DateTime, Utc};
#[cfg(feature = "axum")]
use http::Request;
#[cfg(feature = "axum")]
use http::StatusCode;
use http::header;
use jobloom::ops::{OpsService, Permission};
use jobloom::{
    ClaimRequest, JobLoom, JobLoomError, JobStatus, MemoryBackend, Page, ScheduleDef,
    ScheduleRunStatus, SubmitRunItem, SubmitRunRequest,
};
use serde_json::json;
use tokio::sync::Notify;
use tokio::time::timeout;
#[cfg(feature = "axum")]
use tower::ServiceExt;

#[path = "ops/c29.rs"]
mod c29;
#[path = "ops/dispatch.rs"]
mod dispatch;
#[path = "ops/governance.rs"]
mod governance;
#[path = "ops/steps.rs"]
mod steps;
use c29::{get, message, post, send};

fn writable(loom: &JobLoom) -> OpsService {
    OpsService::new(loom.clone())
        .with_writes()
        .with_authorizer(|_, _| Ok(()))
}

async fn memory() -> JobLoom {
    JobLoom::memory()
}

#[cfg(feature = "sqlite")]
async fn sqlite() -> JobLoom {
    let store = jobloom::backend::sql::SqliteBackend::connect(jobloom::SqliteConfig {
        dsn: "sqlite::memory:".into(),
        auto_migrate: true,
        ..Default::default()
    })
    .await
    .unwrap();
    JobLoom::with_backend("test", Arc::new(store))
}

#[cfg(feature = "postgres")]
async fn postgres() -> JobLoom {
    let store = jobloom::backend::sql::PostgresBackend::connect(jobloom::PostgresConfig {
        dsn: std::env::var("JOBLOOM_TEST_PG_DSN").expect("set a disposable test database"),
        naming: jobloom::DatabaseNamingConfig {
            schema: Some(format!("ops_{}", uuid::Uuid::new_v4().simple())),
            table_prefix: "q_".into(),
        },
        auto_migrate: true,
        ..Default::default()
    })
    .await
    .unwrap();
    JobLoom::with_backend("test", Arc::new(store))
}

#[cfg(feature = "redis")]
async fn redis() -> JobLoom {
    let store = jobloom::backend::redis::RedisBackend::connect(jobloom::RedisConfig {
        url: std::env::var("JOBLOOM_TEST_REDIS_URL").expect("set a disposable test Redis"),
        key_prefix: format!("ops-test-{}", uuid::Uuid::new_v4().simple()),
        ..Default::default()
    })
    .await
    .unwrap();
    JobLoom::with_backend("test", Arc::new(store))
}

macro_rules! ops_cases {
    ($store:ident, $base:ident, $preview:ident, $replay:ident, $grants:ident, $permissions:ident, $views:ident, $steps:ident $(,$reason:literal)?) => {
        $(#[ignore = $reason])?
        #[tokio::test]
        async fn $base() { c29::check($store().await).await; }
        $(#[ignore = $reason])?
        #[tokio::test]
        async fn $preview() { governance::preview($store().await).await; }
        $(#[ignore = $reason])?
        #[tokio::test]
        async fn $replay() { governance::replay($store().await).await; }
        $(#[ignore = $reason])?
        #[tokio::test]
        async fn $grants() { governance::permissions($store().await).await; }
        $(#[ignore = $reason])?
        #[tokio::test]
        async fn $permissions() { dispatch::permissions($store().await).await; }
        $(#[ignore = $reason])?
        #[tokio::test]
        async fn $views() { dispatch::views($store().await).await; }
        $(#[ignore = $reason])?
        #[tokio::test]
        async fn $steps() { steps::check($store().await).await; }
    }
}
ops_cases!(
    memory, c29_memory, c49_memory, c50_memory, c51_memory, c73_memory, c74_memory, c84_memory
);
#[cfg(feature = "sqlite")]
ops_cases!(
    sqlite, c29_sqlite, c49_sqlite, c50_sqlite, c51_sqlite, c73_sqlite, c74_sqlite, c84_sqlite
);
#[cfg(feature = "postgres")]
ops_cases!(
    postgres,
    c29_postgres,
    c49_postgres,
    c50_postgres,
    c51_postgres,
    c73_postgres,
    c74_postgres,
    c84_postgres,
    "needs disposable JOBLOOM_TEST_PG_DSN"
);
#[cfg(feature = "redis")]
ops_cases!(
    redis,
    c29_redis,
    c49_redis,
    c50_redis,
    c51_redis,
    c73_redis,
    c74_redis,
    c84_redis,
    "needs disposable JOBLOOM_TEST_REDIS_URL"
);

#[tokio::test]
async fn permission_requires_an_enabled_controller_and_verified_principal() {
    let loom = JobLoom::memory();
    let id = loom
        .enqueue("fetch", "PRIVATE")
        .unwrap()
        .send()
        .await
        .unwrap()
        .job
        .id;
    let path = format!("jobs/{id}/cancel");
    let local = loom.clone();
    let trusted = OpsService::read_only(loom.backend().clone(), move || local.health())
        .with_authorizer(|_, _| Ok(()))
        .with_writes();
    for mount in [
        trusted,
        OpsService::new(loom.clone()).with_authorizer(|_, _| Ok(())),
        OpsService::new(loom.clone()).with_writes(),
    ] {
        post(&mount, &path, 403).await;
        assert_eq!(
            get(&mount, "jobs", 200).await["jobs"][0]["status"],
            "pending"
        );
    }
    #[derive(Clone)]
    struct Granted(Permission);
    let verified = OpsService::new(loom.clone()).with_writes().with_authorizer(
        |parts, permission| match parts.extensions.get::<Granted>() {
            None => Err(JobLoomError::Unauthorized),
            Some(grant) if grant.0 == permission => Ok(()),
            _ => Err(JobLoomError::Internal("PRIVATE".into())),
        },
    );
    let mut request = message("GET", "jobs", "");
    request
        .headers_mut()
        .insert(header::AUTHORIZATION, "unverified".parse().unwrap());
    assert_eq!(send(&verified, request, 401).await["code"], "unauthorized");
    let mut wrong = message("POST", &path, "");
    wrong.extensions_mut().insert(Granted(Permission::Replay));
    assert_eq!(send(&verified, wrong, 403).await["code"], "forbidden");
    let mut control = message("POST", &path, "");
    control
        .extensions_mut()
        .insert(Granted(Permission::Control));
    assert_eq!(send(&verified, control, 200).await["status"], "cancelled");
    let mut replay = message("POST", "jobs/retry-batch", r#"{"job_ids":["missing"]}"#);
    replay.extensions_mut().insert(Granted(Permission::Replay));
    assert_eq!(
        send(&verified, replay, 200).await["results"][0]["error"]["code"],
        "not_found"
    );
    let mut history = message("GET", "jobs", "");
    history.extensions_mut().insert(Granted(Permission::Read));
    assert_eq!(send(&verified, history, 200).await["jobs"][0]["id"], id);
}

#[tokio::test]
async fn fallback_health_and_unregistered_dispatch_are_sanitized() {
    let loom = JobLoom::with_backend(
        "example",
        Arc::new(MemoryBackend::as_redis_fallback("PRIVATE")),
    );
    let service = writable(&loom);
    let h = get(&service, "health", 200).await;
    assert_eq!(h["backend_mode"], "redis_memory_fallback");
    assert_eq!(h["degraded"], true);
    assert_eq!(
        post(&service, "schedules/PRIVATE/run", 503).await["code"],
        "registry_not_configured"
    );
}

#[tokio::test]
async fn unpaged_reads_require_an_empty_query_after_authorization() {
    let loom = JobLoom::memory();
    let service = OpsService::new(loom.clone());
    for id in ["c", "f", "a", "d", "b", "e"] {
        loom.backend()
            .upsert_schedule(ScheduleDef::every(id, 60), None)
            .await
            .unwrap();
    }
    let inventory = get(&service, "schedules?", 200).await;
    let ids: Vec<_> = inventory["schedules"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["a", "b", "c", "d", "e", "f"]);
    assert!(inventory.get("next_cursor").is_none());
    get(&service, "schedules/a/runs?limit=5", 200).await;

    let unauthorized = service
        .clone()
        .with_authorizer(|_, _| Err(JobLoomError::Unauthorized));
    let forbidden = service
        .clone()
        .with_authorizer(|_, _| Err(JobLoomError::Forbidden));
    let guarded = OpsService::read_only(loom.backend().clone(), || panic!("health was read"));
    for path in ["health", "queues/stats", "schedules"] {
        get(&service, &format!("{path}?"), 200).await;
        get(&unauthorized, &format!("{path}?limit=5"), 401).await;
        get(&forbidden, &format!("{path}?limit=5"), 403).await;
        for query in [
            "limit=5",
            "limit=",
            "cursor=x",
            "limit=1&limit=2",
            "other=PRIVATE",
            "&",
        ] {
            let problem = get(&guarded, &format!("{path}?{query}"), 400).await;
            assert_eq!(problem["code"], "invalid_argument");
        }
    }
}

#[tokio::test]
async fn exact_filters_and_tied_keyset_pages() {
    let start = DateTime::<Utc>::from_timestamp_millis(1_767_225_600_000).unwrap();
    let loom = JobLoom::with_backend("test", Arc::new(MemoryBackend::with_clock(move || start)));
    for _ in 0..4 {
        let mut req = SubmitRunRequest::new("fetch", vec![SubmitRunItem::new(json!("PRIVATE"))]);
        req.queue = "my queue".into();
        req.metadata_json = Some(json!("PRIVATE"));
        loom.submit_run(req).await.unwrap();
        loom.enqueue("convert", "PRIVATE")
            .unwrap()
            .queue("my queue")
            .send()
            .await
            .unwrap();
    }
    let s = OpsService::new(loom);
    for (path, collection) in [
        (
            "jobs?queue=my+queue&status=pending&job_type=fetch&limit=2",
            "jobs",
        ),
        ("runs?status=pending&limit=2", "runs"),
    ] {
        let a = get(&s, path, 200).await;
        let cursor = a["next_cursor"].as_str().unwrap();
        let boundary = String::from_utf8(URL_SAFE_NO_PAD.decode(cursor).unwrap()).unwrap();
        assert_eq!(
            boundary,
            format!("1767225600000:{}", a[collection][1]["id"].as_str().unwrap())
        );
        let b = get(&s, &format!("{path}&cursor={cursor}"), 200).await;
        assert!(b.get("next_cursor").is_none());
        let mut ids = Vec::new();
        for page in [&a, &b] {
            let rows = page[collection].as_array().unwrap();
            assert_eq!(rows.len(), 2);
            for row in rows {
                assert_eq!(row["created_at"], "2026-01-01T00:00:00.000Z");
                if collection == "jobs" {
                    assert_eq!(row["job_type"], "fetch");
                }
                ids.push(row["id"].as_str().unwrap());
            }
        }
        assert!(ids.windows(2).all(|pair| pair[0] > pair[1]));
    }
    assert_eq!(get(&s, "jobs?run_id=other", 200).await, json!({"jobs":[]}));
    assert_eq!(
        get(&s, "runs?status=completed", 200).await,
        json!({"runs":[]})
    );
    for path in [
        "jobs?limit=0",
        "jobs?limit=201",
        "runs?status=dead",
        "jobs?status=failed",
        "jobs?status=dead&status=pending",
        "jobs?queue=",
        "jobs?bad=1",
        "runs?cursor=x=",
        "jobs?cursor=%%%",
        "jobs?queue=%ff",
        "jobs?queue=%0",
        "jobs/a%2fb/attempts",
        "jobs/%2E%2e/attempts",
        "jobs/id/attempts?limit=0",
        "schedules/x/runs?limit=0",
    ] {
        assert_eq!(get(&s, path, 400).await["code"], "invalid_argument");
    }
    for raw in [
        "01:j",
        "1:",
        "-1:j",
        "9999999999999999:j",
        "missing_delimiter",
    ] {
        get(
            &s,
            &format!("jobs?cursor={}", URL_SAFE_NO_PAD.encode(raw)),
            400,
        )
        .await;
    }
}

async fn dead_job(l: &JobLoom) -> String {
    let id = l
        .enqueue("fetch", "PRIVATE")
        .unwrap()
        .send()
        .await
        .unwrap()
        .job
        .id;
    let c = l
        .backend()
        .claim(ClaimRequest::new("a"))
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(c.job.id, id);
    l.backend()
        .fail_or_retry(&c.lease(), Some("PRIVATE".into()), "PRIVATE".into(), None)
        .await
        .unwrap();
    id
}

#[tokio::test]
async fn retry_batch_validates_every_id_and_preserves_partial_outcomes() {
    let l = JobLoom::memory();
    let a = dead_job(&l).await;
    let b = dead_job(&l).await;
    let s = writable(&l);
    let path = "jobs/retry-batch";
    for bad in [
        json!({}).to_string(),
        json!({"job_ids":[]}).to_string(),
        json!({"job_ids":[a,a]}).to_string(),
        json!({"job_ids":[a,""]}).to_string(),
        json!({"job_ids":[a],"extra":true}).to_string(),
        json!([[a]]).to_string(),
        json!({"job_ids":(0..101).map(|x|x.to_string()).collect::<Vec<_>>()}).to_string(),
        format!(r#"{{"job_ids":["x"],"job_ids":["{a}"]}}"#),
        format!("{}{}", json!({"job_ids":[a]}), " ".repeat(64 * 1024)),
    ] {
        assert_eq!(
            send(&s, message("POST", path, bad), 400).await["code"],
            "invalid_argument"
        );
    }
    let mut request = message("POST", path, json!({"job_ids":[a]}).to_string());
    request
        .headers_mut()
        .insert(header::CONTENT_TYPE, "text/plain".parse().unwrap());
    send(&s, request, 400).await;
    send(&s, message("POST", &format!("jobs/{a}/retry"), "{}"), 400).await;
    assert_eq!(
        l.backend().get_job(&a).await.unwrap().status,
        JobStatus::Dead
    );
    let result = send(
        &s,
        message("POST", path, json!({"job_ids":["missing",a]}).to_string()),
        200,
    )
    .await;
    assert_eq!(result["results"][0]["error"]["code"], "not_found");
    assert_eq!(result["results"][1], json!({"id":a,"ok":true}));
    assert_eq!(
        post(&s, &format!("jobs/{a}/retry"), 409).await["code"],
        "invalid_state_transition"
    );
    assert_eq!(
        post(&s, &format!("jobs/{b}/retry"), 200).await["status"],
        "pending"
    );
}

#[tokio::test]
async fn run_controls_project_children_and_never_expose_metadata() {
    let l = JobLoom::memory();
    let mut req = SubmitRunRequest::new(
        "work",
        vec![
            SubmitRunItem::new(json!("PRIVATE")),
            SubmitRunItem::new(json!("PRIVATE")),
        ],
    );
    req.metadata_json = Some(json!({"PRIVATE":true}));
    let id = l.submit_run(req).await.unwrap().id;
    let s = writable(&l);
    assert_eq!(
        post(&s, &format!("runs/{id}/pause"), 200).await["control_status"],
        "paused"
    );
    assert_eq!(
        post(&s, &format!("runs/{id}/resume"), 200).await["control_status"],
        "active"
    );
    let c = l
        .backend()
        .claim(ClaimRequest::new("worker"))
        .await
        .unwrap()
        .pop()
        .unwrap();
    l.backend()
        .fail_or_retry(&c.lease(), None, "PRIVATE".into(), None)
        .await
        .unwrap();
    let child = post(&s, &format!("runs/{id}/rerun-failed"), 201).await;
    assert_eq!(child["parent_run_id"], id);
    assert_eq!(child["total_items"], 1);
    assert_eq!(
        post(&s, &format!("runs/{id}/clone"), 201).await["total_items"],
        2
    );
    assert_eq!(
        post(&s, &format!("runs/{id}/cancel"), 200).await["status"],
        "cancelled"
    );
    assert_eq!(
        post(&s, &format!("runs/{id}/cancel"), 409).await["code"],
        "invalid_state_transition"
    );
}

#[tokio::test]
async fn manual_dispatch_returns_before_completion_and_survives_request_drop() {
    let l = JobLoom::memory();
    let release = Arc::new(Notify::new());
    let gate = release.clone();
    let mut def = ScheduleDef::every("daily task", 60);
    def.description = Some("PRIVATE".into());
    l.register_schedule(def, move || {
        let gate = gate.clone();
        async move {
            gate.notified().await;
            Ok(Some("PRIVATE".to_owned()))
        }
    })
    .await
    .unwrap();
    let s = writable(&l);
    assert_eq!(
        post(&s, "schedules/daily%20task/pause", 200).await["paused"],
        true
    );
    let initial = timeout(
        Duration::from_secs(2),
        post(&s, "schedules/daily%20task/run", 202),
    )
    .await
    .unwrap();
    assert_eq!(initial["status"], "running");
    assert_eq!(initial["trigger_source"], "manual");
    assert_eq!(
        post(&s, "schedules/daily%20task/run", 409).await["code"],
        "schedule_already_running"
    );
    release.notify_one();
    timeout(Duration::from_secs(2), async {
        loop {
            let runs = l
                .backend()
                .list_schedule_runs("daily task", Page::default())
                .await
                .unwrap();
            if runs[0].status == ScheduleRunStatus::Completed {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        post(&s, "schedules/daily%20task/resume", 200).await["paused"],
        false
    );
    assert_eq!(
        get(&s, "schedules/daily%20task/runs?limit=1", 200).await["runs"][0]["status"],
        "completed"
    );
    assert_eq!(
        get(&s, "schedules", 200).await["schedules"][0]["last_status"],
        "completed"
    );
}

#[cfg(feature = "axum")]
#[tokio::test]
async fn axum_mount_is_only_a_tower_forwarder() {
    let s = OpsService::new(JobLoom::memory());
    let app = axum::Router::new().nest("/_jobloom", s.into_router());
    for (method, path, expected) in [
        ("GET", "/jobs", StatusCode::OK),
        ("GET", "/workers", StatusCode::OK),
        ("POST", "/jobs/id/cancel", StatusCode::FORBIDDEN),
    ] {
        let req = Request::builder()
            .method(method)
            .uri(format!("/_jobloom/api/v1{path}"))
            .body(axum::body::Body::empty())
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), expected);
    }
}

#[tokio::test]
async fn workers_endpoint_filters_projects_expiry_and_strips_metadata() {
    use std::sync::atomic::{AtomicI64, Ordering};
    let clock_ms = Arc::new(AtomicI64::new(1_767_225_600_000));
    let clk = clock_ms.clone();
    let backend = Arc::new(MemoryBackend::with_clock(move || {
        DateTime::from_timestamp_millis(clk.load(Ordering::SeqCst)).unwrap()
    }));
    let l = JobLoom::with_backend("ops", backend);
    let mut w_b = jobloom::WorkerUpsertRequest::new("w_b");
    w_b.service_name = "ingest".into();
    w_b.queues = vec!["bulk".into()];
    w_b.job_types = vec!["crawl.a".into()];
    w_b.concurrency = 2;
    w_b.metadata_json = Some(json!({"host": "PRIVATE_HOST"}));
    w_b.ttl_ms = 1000;
    l.backend().upsert_worker(w_b).await.unwrap();

    let mut w_a = jobloom::WorkerUpsertRequest::new("w_a");
    w_a.service_name = "ingest".into();
    w_a.queues = vec!["fast".into()];
    w_a.job_types = vec!["crawl.b".into()];
    w_a.concurrency = 1;
    w_a.ttl_ms = 500;
    l.backend().upsert_worker(w_a).await.unwrap();

    clock_ms.fetch_add(600, Ordering::SeqCst);
    let s = OpsService::new(l.clone()).with_authorizer(|_, p| {
        if p == Permission::Read {
            Ok(())
        } else {
            Err(JobLoomError::Forbidden)
        }
    });
    let all = get(&s, "workers", 200).await;
    let raw = all.to_string();
    assert!(!raw.contains("PRIVATE_HOST"));
    assert!(!raw.contains("metadata_json"));
    assert!(!raw.contains("updated_at"));
    assert_eq!(all["workers"][0]["worker_id"], "w_a");
    assert_eq!(all["workers"][0]["status"], "offline");
    assert_eq!(all["workers"][1]["worker_id"], "w_b");
    assert_eq!(all["workers"][1]["status"], "online");

    let filtered = get(&s, "workers?status=online&queue=bulk&job_type=crawl.a", 200).await;
    assert_eq!(filtered["workers"].as_array().unwrap().len(), 1);
    assert_eq!(filtered["workers"][0]["worker_id"], "w_b");
    assert_eq!(
        get(&s, "workers?", 200).await["workers"]
            .as_array()
            .unwrap()
            .len(),
        2
    );

    for bad in [
        "workers?limit=5",
        "workers?cursor=abc",
        "workers?status=unknown",
        "workers?status=online&status=offline",
        "workers?queue=",
        "workers?job_type=",
        "workers?extra=1",
    ] {
        assert_eq!(get(&s, bad, 400).await["code"], "invalid_argument", "{bad}");
    }

    let denied = OpsService::new(l).with_authorizer(|_, _| Err(JobLoomError::Forbidden));
    assert_eq!(
        get(&denied, "workers?limit=5", 403).await["code"],
        "forbidden"
    );
}
