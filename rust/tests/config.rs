use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

use jobloom::{
    BackendMode, CancellationToken, ClaimRequest, ConfigScopeType, ExecutionResult, JobLoom,
    MemoryBackend, QueueStore, RUNTIME_NAMESPACE, RuntimeOptions, UpsertConfigRequest,
};
use serde_json::json;

#[tokio::test]
async fn c35_dynamic_config_layered_merge_and_cas() {
    let loom = JobLoom::with_backend("ingest", Arc::new(MemoryBackend::new()));
    let e1 = loom
        .upsert_config(
            UpsertConfigRequest::new(
                ConfigScopeType::Global,
                "default",
                json!({"max_pages": 5, "timeout_ms": 3000, "nested": {"a": 1, "b": 2}}),
            )
            .namespace("crawler")
            .updated_by("ops"),
        )
        .await
        .unwrap();
    assert_eq!(e1.revision, 1);
    assert_eq!(e1.updated_by.as_deref(), Some("ops"));

    loom.upsert_config(
        UpsertConfigRequest::new(
            ConfigScopeType::Service,
            "ingest",
            json!({"max_pages": 10, "nested": {"b": 3}}),
        )
        .namespace("crawler"),
    )
    .await
    .unwrap();
    loom.upsert_config(
        UpsertConfigRequest::new(ConfigScopeType::Worker, "w1", json!({"timeout_ms": null}))
            .namespace("crawler"),
    )
    .await
    .unwrap();

    let err = loom
        .upsert_config(
            UpsertConfigRequest::new(ConfigScopeType::Global, "default", json!({"max_pages": 6}))
                .namespace("crawler")
                .expected_revision(99),
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), "invalid_state_transition");

    let eff = loom
        .get_effective_config("crawler", Some("ingest"), Some("default"), Some("w1"))
        .await
        .unwrap();
    assert_eq!(eff.config, json!({"max_pages": 10, "nested": {"a": 1, "b": 3}}));
    assert!(
        loom.delete_config(ConfigScopeType::Worker, "w1", "crawler")
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn c36_schema_validation_and_secret_guard() {
    let loom = JobLoom::memory();
    assert_eq!(
        loom.register_config_schema(RUNTIME_NAMESPACE, json!({"type": "object"}), None)
            .await
            .unwrap_err()
            .code(),
        "invalid_argument"
    );

    loom.register_config_schema(
        "crawler",
        json!({
            "type": "object",
            "additionalProperties": false,
            "required": ["max_pages"],
            "properties": {
                "max_pages": {"type": "integer", "minimum": 1, "maximum": 100},
                "mode": {"type": "string", "enum": ["fast", "polite"]}
            }
        }),
        Some("Crawler defaults".into()),
    )
    .await
    .unwrap();

    for (ns, cfg) in [
        ("crawler", json!({"max_pages": 200})),
        ("crawler", json!({"max_pages": 10, "extra": true})),
        ("crawler", json!({"mode": "fast"})),
        ("runtime", json!({"local_limit": 0})),
        ("custom", json!({"api_key": "plain"})),
        ("custom", json!({"nested": {"password": "123"}})),
        ("custom", json!({"cookie": "sid=abc"})),
        ("custom", json!({"header": "Bearer secret"})),
        ("custom", json!({"dsn": "postgres://user:pass@localhost/db"})),
    ] {
        assert_eq!(
            loom.upsert_config(
                UpsertConfigRequest::new(ConfigScopeType::Global, "default", cfg).namespace(ns)
            )
            .await
            .unwrap_err()
            .code(),
            "invalid_argument",
            "expected rejection for namespace={ns}"
        );
    }

    loom.upsert_config(
        UpsertConfigRequest::new(
            ConfigScopeType::Global,
            "default",
            json!({"max_pages": 20, "mode": "polite"}),
        )
        .namespace("crawler"),
    )
    .await
    .unwrap();
    loom.upsert_config(
        UpsertConfigRequest::new(ConfigScopeType::Worker, "w1", json!({"mode": "fast"}))
            .namespace("crawler"),
    )
    .await
    .unwrap();

    let schemas = loom.list_config_schemas().await.unwrap();
    let names: Vec<_> = schemas.iter().map(|s| s.namespace.as_str()).collect();
    assert_eq!(names, vec!["crawler", "runtime"]);
}

#[tokio::test]
async fn c37_runtime_global_limit_and_draining_hot_reload() {
    let store = Arc::new(MemoryBackend::new());
    let loom = JobLoom::with_backend("svc", store.clone());

    loom.upsert_config(UpsertConfigRequest::new(
        ConfigScopeType::Queue,
        "default",
        json!({"global_limit": 1}),
    ))
    .await
    .unwrap();
    loom.enqueue("work", json!({})).unwrap().send().await.unwrap();
    loom.enqueue("work", json!({})).unwrap().send().await.unwrap();

    let c1 = store
        .claim(ClaimRequest {
            worker_id: "w1".into(),
            queue: "default".into(),
            limit: 2,
            lease_duration_ms: 5_000,
            accepted_job_types: None,
        })
        .await
        .unwrap();
    assert_eq!(c1.len(), 1);
    let c2 = store
        .claim(ClaimRequest {
            worker_id: "w2".into(),
            queue: "default".into(),
            limit: 1,
            lease_duration_ms: 5_000,
            accepted_job_types: None,
        })
        .await
        .unwrap();
    assert!(c2.is_empty());
    store.complete(&c1[0].lease(), None).await.unwrap();
    let c3 = store
        .claim(ClaimRequest {
            worker_id: "w2".into(),
            queue: "default".into(),
            limit: 1,
            lease_duration_ms: 5_000,
            accepted_job_types: None,
        })
        .await
        .unwrap();
    assert_eq!(c3.len(), 1);
    store.complete(&c3[0].lease(), None).await.unwrap();

    // Hot-reload draining + on_config_change.
    let cb_hits = Arc::new(AtomicUsize::new(0));
    let cb_ref = cb_hits.clone();
    loom.on_config_change("crawler", move |_| {
        cb_ref.fetch_add(1, Ordering::Relaxed);
    })
    .unwrap();

    let processed = Arc::new(AtomicUsize::new(0));
    let p_ref = processed.clone();
    loom.register_job("work", move |_ctx, _job| {
        let p = p_ref.clone();
        async move {
            p.fetch_add(1, Ordering::Relaxed);
            ExecutionResult::completed(None)
        }
    })
    .unwrap();

    loom.upsert_config(UpsertConfigRequest::new(
        ConfigScopeType::Service,
        "svc",
        json!({"draining": true, "local_limit": 1}),
    ))
    .await
    .unwrap();

    let cancel = CancellationToken::new();
    let runner = {
        let l = loom.clone();
        let c = cancel.clone();
        let mut opts = RuntimeOptions::default();
        opts.concurrency = 2;
        opts.poll_interval = Duration::from_millis(20);
        tokio::spawn(async move { l.start_with(opts, c).await })
    };

    loom.enqueue("work", json!({})).unwrap().send().await.unwrap();
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(processed.load(Ordering::Relaxed), 0);

    loom.upsert_config(
        UpsertConfigRequest::new(
            ConfigScopeType::Global,
            "default",
            json!({"max_pages": 12}),
        )
        .namespace("crawler"),
    )
    .await
    .unwrap();
    loom.upsert_config(UpsertConfigRequest::new(
        ConfigScopeType::Service,
        "svc",
        json!({"draining": false, "local_limit": 2}),
    ))
    .await
    .unwrap();

    for _ in 0..80 {
        if processed.load(Ordering::Relaxed) >= 1 && cb_hits.load(Ordering::Relaxed) >= 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    cancel.cancel();
    runner.await.unwrap().unwrap();
    assert_eq!(processed.load(Ordering::Relaxed), 1);
    assert!(cb_hits.load(Ordering::Relaxed) >= 1);
}

#[test]
fn c38_backend_aware_runtime_defaults() {
    let mem = RuntimeOptions::for_backend(BackendMode::Memory);
    assert_eq!(mem.poll_interval, Duration::from_millis(250));
    assert_eq!(mem.scheduler_interval, Duration::from_secs(1));

    let sqlite = RuntimeOptions::for_backend(BackendMode::Sqlite);
    assert_eq!(sqlite.poll_interval, Duration::from_millis(750));
    assert_eq!(sqlite.scheduler_interval, Duration::from_secs(2));

    let pg = RuntimeOptions::for_backend(BackendMode::Postgres);
    assert_eq!(pg.poll_interval, Duration::from_secs(2));
    assert_eq!(pg.scheduler_interval, Duration::from_secs(2));

    let redis = RuntimeOptions::for_backend(BackendMode::Redis);
    assert_eq!(redis.poll_interval, Duration::from_millis(500));
    assert_eq!(redis.scheduler_interval, Duration::from_secs(2));
}

#[cfg(feature = "http-service")]
#[tokio::test]
async fn ops_config_http_routes_enforce_permissions_and_secret_guard() {
    use bytes::Bytes;
    use http::{Method, Request, StatusCode, header};
    use http_body_util::{BodyExt, Full};
    use jobloom::OpsService;

    let loom = JobLoom::memory();
    let ro = OpsService::new(loom.clone());
    let req = Request::builder()
        .method(Method::POST)
        .uri("/api/v1/configs")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::from(
            r#"{"scope_type":"global","scope_id":"default","config":{"global_limit":3}}"#,
        )))
        .unwrap();
    assert_eq!(ro.handle(req).await.status(), StatusCode::FORBIDDEN);

    let rw = OpsService::new(loom)
        .with_writes()
        .with_authorizer(|_, _| Ok(()));
    let req = Request::builder()
        .method(Method::POST)
        .uri("/api/v1/configs")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::from(
            r#"{"scope_type":"queue","scope_id":"default","namespace":"runtime","config":{"global_limit":3}}"#,
        )))
        .unwrap();
    let resp = rw.handle(req).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let parsed: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(parsed["revision"], 1);

    let bad = Request::builder()
        .method(Method::POST)
        .uri("/api/v1/configs")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::from(
            r#"{"scope_type":"global","scope_id":"default","namespace":"app","config":{"password":"bad"}}"#,
        )))
        .unwrap();
    assert_eq!(rw.handle(bad).await.status(), StatusCode::BAD_REQUEST);

    let schemas_req = Request::builder()
        .method(Method::GET)
        .uri("/api/v1/config-schemas")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let resp = rw.handle(schemas_req).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let parsed: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(parsed["schemas"][0]["namespace"], "runtime");
}
