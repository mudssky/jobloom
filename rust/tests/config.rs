use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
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
    assert_eq!(
        eff.config,
        json!({"max_pages": 10, "nested": {"a": 1, "b": 3}})
    );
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
        (
            "custom",
            json!({"dsn": "postgres://example:***@example.invalid/db"}),
        ),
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
    loom.enqueue("work", json!({}))
        .unwrap()
        .send()
        .await
        .unwrap();
    loom.enqueue("work", json!({}))
        .unwrap()
        .send()
        .await
        .unwrap();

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
    let reloaded = Arc::new(AtomicBool::new(false));
    let cb_ref = reloaded.clone();
    loom.on_config_change("crawler", move |cfg| {
        cb_ref.store(cfg.config["max_pages"] == 12, Ordering::Relaxed);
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
        let opts = RuntimeOptions {
            concurrency: 2,
            poll_interval: Duration::from_millis(20),
            ..Default::default()
        };
        tokio::spawn(async move { l.start_with(opts, c).await })
    };

    loom.enqueue("work", json!({}))
        .unwrap()
        .send()
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(processed.load(Ordering::Relaxed), 0);

    loom.upsert_config(
        UpsertConfigRequest::new(ConfigScopeType::Global, "default", json!({"max_pages": 12}))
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
        if processed.load(Ordering::Relaxed) >= 1 && reloaded.load(Ordering::Relaxed) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    cancel.cancel();
    runner.await.unwrap().unwrap();
    assert_eq!(processed.load(Ordering::Relaxed), 1);
    assert!(reloaded.load(Ordering::Relaxed));
}

#[tokio::test]
async fn conflicting_leader_ttl_is_reported_before_startup() {
    let app = JobLoom::memory();
    let stop = CancellationToken::new();
    stop.cancel();
    let mut options = RuntimeOptions::for_backend(BackendMode::Sqlite);
    options.leader_ttl = Duration::from_secs(3);
    let err = app
        .start_with(options.clone(), stop.clone())
        .await
        .unwrap_err();
    assert_eq!(err.code(), "invalid_argument");
    assert!(err.to_string().contains("leader_ttl"));
    assert!(err.to_string().contains("6s"));
    options.scheduler_interval = Duration::from_secs(1);
    app.start_with(options, stop).await.unwrap();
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

#[tokio::test]
async fn replaced_layer_resumes_workers_and_increases_real_capacity() {
    let loom = JobLoom::memory()
        .with_lease_duration(Duration::from_millis(450))
        .unwrap();
    let (tx, mut changes) = tokio::sync::mpsc::unbounded_channel();
    loom.on_config_change("runtime", move |cfg| {
        let _ = tx.send(cfg);
    })
    .unwrap();
    let (started, mut entered) = tokio::sync::mpsc::unbounded_channel();
    let release = CancellationToken::new();
    let gate = release.clone();
    loom.register_job("held", move |_, _| {
        let gate = gate.clone();
        let _ = started.send(());
        async move {
            gate.cancelled().await;
            ExecutionResult::completed(None)
        }
    })
    .unwrap();
    let config = |doc| UpsertConfigRequest::new(ConfigScopeType::Global, "default", doc);
    loom.upsert_config(config(json!({"draining":true})))
        .await
        .unwrap();
    for _ in 0..2 {
        loom.enqueue("held", json!({}))
            .unwrap()
            .send()
            .await
            .unwrap();
    }
    let stop = CancellationToken::new();
    let runner = {
        let app = loom.clone();
        let cancel = stop.clone();
        let options = RuntimeOptions {
            poll_interval: Duration::from_secs(60),
            ..Default::default()
        };
        tokio::spawn(async move { app.start_with(options, cancel).await })
    };
    let result = tokio::time::timeout(Duration::from_secs(3), async {
        assert_eq!(changes.recv().await.unwrap().revision, 1);
        loom.delete_config(ConfigScopeType::Global, "default", "runtime")
            .await
            .unwrap();
        let next = loom
            .upsert_config(config(json!({"local_limit":2})))
            .await
            .unwrap();
        assert_eq!(next.revision, 1);
        entered.recv().await.unwrap();
        entered.recv().await.unwrap();
    })
    .await;
    release.cancel();
    stop.cancel();
    runner.await.unwrap().unwrap();
    result.expect("both worker slots should become available without waiting for the old poll");
}

#[tokio::test]
async fn nested_schema_validation_and_sparse_overrides() {
    let app = JobLoom::memory();
    for invalid in [
        json!({"properties":{"page":{"type":"integer","minimum":"1"}}}),
        json!({"required":[1]}),
        json!({"properties":{"nested":{"properties":{"cookie":{"type":"string"}}}}}),
        json!({"properties":{"proxy":{"type":"string","default":"redis://:***@example.invalid"}}}),
        json!({"properties":{"mode":{"enum":[]}}}),
    ] {
        assert_eq!(
            app.register_config_schema("app", invalid, None)
                .await
                .unwrap_err()
                .code(),
            "invalid_argument"
        );
    }
    let nested =
        json!({"type":"object","required":["count"],"properties":{"count":{"type":"integer"}}});
    app.register_config_schema("app", json!({"properties":{"nested":nested}}), None)
        .await
        .unwrap();
    let input =
        |scope| UpsertConfigRequest::new(scope, "default", json!({"nested":{}})).namespace("app");
    assert_eq!(
        app.upsert_config(input(ConfigScopeType::Global))
            .await
            .unwrap_err()
            .code(),
        "invalid_argument"
    );
    app.upsert_config(input(ConfigScopeType::Worker))
        .await
        .unwrap();
}

#[cfg(feature = "http-service")]
#[tokio::test]
async fn config_actions_reject_ambiguous_targets_before_writes() {
    use bytes::Bytes;
    use http::{Request, StatusCode};
    use http_body_util::Full;
    use jobloom::{ConfigFilter, OpsService};

    let app = JobLoom::memory();
    let rw = OpsService::new(app.clone())
        .with_writes()
        .with_authorizer(|_, _| Ok(()));
    let ok = json!({"scope_type":"global","scope_id":"default","config":{}});
    for (uri, body) in [
        ("/api/v1/configs?bad=1", ok.clone()),
        (
            "/api/v1/configs",
            json!({"scope_type":"global","scope_id":"","config":{}}),
        ),
        (
            "/api/v1/configs",
            json!({"scope_type":"global","scope_id":"default","config":{},"expected_revision":null}),
        ),
        (
            "/api/v1/configs",
            json!({"scope_type":"global","scope_id":"default","config":{},"updated_by":"x".repeat(256)}),
        ),
        (
            "/api/v1/configs/delete",
            json!({"scope_type":"global","scope_id":"default","namespace":null}),
        ),
    ] {
        let req = Request::post(uri)
            .body(Full::new(Bytes::from(body.to_string())))
            .unwrap();
        assert_eq!(rw.handle(req).await.status(), StatusCode::BAD_REQUEST);
    }
    let req = Request::get("/api/v1/configs?&")
        .body(Full::new(Bytes::new()))
        .unwrap();
    assert_eq!(rw.handle(req).await.status(), StatusCode::BAD_REQUEST);
    assert!(
        app.list_configs(ConfigFilter::default())
            .await
            .unwrap()
            .is_empty()
    );
}
