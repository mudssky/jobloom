//! All tests require an isolated test server. One random prefix per case;
//! no global commands, cleanup scans or reliance on empty server state.
#![cfg(feature = "redis")]
mod support;

use std::sync::Arc;

use jobloom::RedisConfig;
use jobloom::backend::redis::RedisBackend;
use uuid::Uuid;

async fn fixture(_case: &str) -> support::Fixture {
    let config = RedisConfig {
        url: std::env::var("JOBLOOM_TEST_REDIS_URL").expect("set JOBLOOM_TEST_REDIS_URL"),
        key_prefix: format!("jobloom-test-{}", Uuid::new_v4().simple()),
        ..Default::default()
    };
    let store = RedisBackend::connect(config).await.unwrap();
    support::Fixture::new(Arc::new(store), None)
}

support::conformance!(fixture, "requires test Redis");

#[path = "support/cutover.rs"]
mod cutover;

#[tokio::test]
#[ignore = "requires test Redis"]
async fn c56_governance_cutover() {
    use jobloom::{OpsReader, ResourceLimitStore};
    use redis::AsyncCommands;
    use serde_json::json;
    let cfg = RedisConfig {
        url: std::env::var("JOBLOOM_TEST_REDIS_URL").expect("disposable Redis"),
        key_prefix: format!("upgrade-{}", Uuid::new_v4().simple()),
        ..Default::default()
    };
    let prefix = format!("{}:v1/", cfg.key_prefix);
    let mut conn = redis::Client::open(cfg.url.as_str())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    // Previous layout: no expiry, pause, standalone-death or Worker-expiry
    // indexes. Keep the receipt and ready streams intact across the barrier.
    let mut seed = redis::pipe();
    seed.atomic()
        .set(format!("{prefix}version"), "0001")
        .ignore()
        .set(format!("{prefix}initialized"), "1")
        .ignore()
        .zadd(format!("{prefix}queues"), "default", 0)
        .ignore()
        .hset(format!("{prefix}q:7:default:receipts"), "kept", "legacy")
        .ignore();
    for (id, status) in [("legacy", "pending"), ("previous", "dead")] {
        let mut row = json!({
            "id":id,"queue":"default","job_type":"fetch","payload_json":"{}","priority":0,"status":status,
            "attempts":0,"max_attempts":3,"fencing_token":"9007199254740993","run_at":1,"created_at":1,"updated_at":1
        });
        let entry = format!("{:014}{id}", 1);
        if status == "pending" {
            row["submission_id"] = json!("kept");
            for kind in ["-", "5:fetch"] {
                seed.zadd(format!("{prefix}q:7:default:ready:{kind}"), &entry, 0)
                    .ignore();
            }
        } else {
            row["finished_at"] = json!(2);
            row["last_error_code"] = json!("remote_busy");
        }
        seed.hset(format!("{prefix}jobs"), id, row.to_string())
            .ignore()
            .hset(format!("{prefix}q:7:default:counts"), status, 1)
            .ignore();
        for pair in ["--", "7:default-", "-5:fetch", "7:default5:fetch"] {
            for field in ["-".into(), format!("{}:{status}", status.len())] {
                seed.zadd(format!("{prefix}list:{pair}{field}"), &entry, 0)
                    .ignore();
            }
        }
    }
    for key in ["A", "B"] {
        let row = json!({"resource_key":key,"max_concurrency":1,"updated_at":1,"next_allowed_at":99999999999999_i64});
        seed.hset(format!("{prefix}resource_limits"), key, row.to_string())
            .ignore()
            .zadd(format!("{prefix}resource_limits:keys"), key, 0)
            .ignore();
    }
    seed.query_async::<()>(&mut conn).await.unwrap();
    assert_eq!(
        RedisBackend::connect(cfg.clone())
            .await
            .err()
            .unwrap()
            .code(),
        "invalid_state_transition"
    );
    let marker = format!("{prefix}version");
    assert_eq!(conn.get::<_, String>(&marker).await.unwrap(), "0001");
    let mut inspected = 0;
    for _ in 0..12 {
        let page = RedisBackend::upgrade_storage(&cfg, 1).await.unwrap();
        assert!(page.inspected <= 1);
        inspected += page.inspected;
        assert_eq!(conn.get::<_, String>(&marker).await.unwrap(), page.version);
        if page.done {
            break;
        }
        assert_eq!(
            RedisBackend::connect(cfg.clone())
                .await
                .err()
                .unwrap()
                .code(),
            "invalid_state_transition"
        );
    }
    assert_eq!(inspected, 3);
    assert_eq!(conn.get::<_, String>(&marker).await.unwrap(), "0004");
    let done = RedisBackend::upgrade_storage(&cfg, 1).await.unwrap();
    assert!(done.done && done.inspected == 0);
    let store = RedisBackend::connect(cfg).await.unwrap();
    assert!(
        store
            .get_resource_limit("A")
            .await
            .unwrap()
            .unwrap()
            .next_allowed_at
            .is_none()
    );
    assert_eq!(
        store.preview_dead_jobs(Default::default()).await.unwrap()[0].id,
        "previous"
    );
    cutover::check(&store).await;
}

// Use a fresh connection for each old-client probe, not a cached marker.
async fn legacy_dispatch(cfg: &RedisConfig, source: &[u8], op: &str) -> serde_json::Value {
    let mut conn = redis::Client::open(cfg.url.as_str())
        .expect("disposable Redis")
        .get_multiplexed_async_connection()
        .await
        .map_err(|_| "test Redis unavailable")
        .unwrap();
    let raw: String = redis::cmd("EVAL")
        .arg(source)
        .arg(1)
        .arg(&cfg.key_prefix)
        .arg(op)
        .arg(r#"{"worker_id":"legacy"}"#)
        .query_async(&mut conn)
        .await
        .unwrap();
    serde_json::from_str(&raw).unwrap()
}

#[tokio::test]
#[ignore = "requires test Redis"]
async fn c76_dispatch_layout_barrier() {
    use jobloom::{Backend, DispatchStore, DueSchedules};
    use redis::AsyncCommands;
    use serde_json::json;
    use sha2::{Digest, Sha256};
    let legacy = std::env::var_os("JOBLOOM_TEST_REDIS_0002_SCRIPT")
        .filter(|path| !path.is_empty())
        .map(|path| {
            assert_eq!(std::env::var("JOBLOOM_TEST_EPHEMERAL").as_deref(), Ok("1"));
            let bytes = std::fs::read(path).expect("test-only Redis 0002 source");
            assert_eq!(
                Sha256::digest(&bytes)
                    .iter()
                    .map(|b| format!("{b:02x}"))
                    .collect::<String>(),
                "b413335d033e8948cd88b8757ad0751c598c053c8e3a174160c35bef40f029d3"
            );
            bytes
        });
    let cfg = RedisConfig {
        url: std::env::var("JOBLOOM_TEST_REDIS_URL").expect("disposable Redis"),
        key_prefix: format!("dispatch-upgrade-{}", Uuid::new_v4().simple()),
        ..Default::default()
    };
    let prefix = format!("{}:v1/", cfg.key_prefix);
    let mut conn = redis::Client::open(cfg.url.as_str())
        .expect("disposable Redis")
        .get_multiplexed_async_connection()
        .await
        .map_err(|_| "test Redis unavailable")
        .unwrap();
    let mut seed = redis::pipe();
    seed.atomic()
        .set(format!("{prefix}version"), "0002")
        .ignore()
        .set(format!("{prefix}initialized"), "1")
        .ignore();
    for i in 0..35 {
        let id = if i == 0 {
            "cb".into()
        } else {
            format!("other{i:02}")
        };
        let doc = json!({"id":id,"name":id,"interval_seconds":60,"timezone":"UTC","mode":"cas","enabled":true,"allow_concurrent":false,
            "paused":i==0,"revision":7,"next_run_at":60000,"updated_at":1000,"consecutive_failures":0});
        seed.hset(format!("{prefix}schedules"), &id, doc.to_string())
            .ignore()
            .zadd(format!("{prefix}schedule_ids"), &id, 0)
            .ignore();
    }
    for id in ["old1", "old2"] {
        let doc = json!({"id":id,"schedule_id":"cb","trigger_source":"manual","instance_id":"old","status":"completed",
            "started_at":1000,"finished_at":1000,"duration_ms":0});
        seed.hset(format!("{prefix}schedule_runs"), id, doc.to_string())
            .ignore();
        for key in ["history", "finished"] {
            seed.zadd(
                format!("{prefix}schedule:{key}:cb"),
                format!("{:014}{id}", 1000),
                0,
            )
            .ignore();
        }
    }
    let run = json!({"id":"r","task_type":"fetch","queue":"default","status":"completed","control_status":"active",
        "total_items":1,"completed_items":1,"failed_items":0,"cancelled_items":0,"running_items":0,"run_concurrency":1,
        "created_at":1000,"started_at":1000,"finished_at":1000,"updated_at":1000});
    let job = json!({"id":"x","run_id":"r","item_key":"x","job_type":"fetch","queue":"default","payload_json":"{}","priority":0,
        "status":"completed","attempts":1,"max_attempts":3,"fencing_token":"1","created_at":1000,"started_at":1000,
        "finished_at":1000,"updated_at":1000,"run_at":1000});
    seed.hset(format!("{prefix}runs"), "r", run.to_string())
        .ignore()
        .hset(format!("{prefix}jobs"), "x", job.to_string())
        .ignore()
        .zadd(
            format!("{prefix}run:members:r"),
            format!("{:014}x", 1000),
            0,
        )
        .ignore()
        .query_async::<()>(&mut conn)
        .await
        .unwrap();
    if let Some(source) = &legacy {
        let reply = legacy_dispatch(&cfg, source, "list_schedules").await;
        assert_eq!(reply["data"].as_array().unwrap().len(), 35);
    }
    for n in [16, 16, 3] {
        assert_eq!(
            RedisBackend::connect(cfg.clone())
                .await
                .err()
                .unwrap()
                .code(),
            "invalid_state_transition"
        );
        assert_eq!(
            conn.get::<_, String>(format!("{prefix}version"))
                .await
                .unwrap(),
            "0002"
        );
        // Every page opens a new connection, with no in-process cursor.
        let page = RedisBackend::upgrade_storage(&cfg, 16).await.unwrap();
        assert_eq!((page.inspected, page.done), (n, n == 3));
        assert_eq!(page.version, if n == 3 { "0004" } else { "0002" });
    }
    let again = RedisBackend::upgrade_storage(&cfg, 16).await.unwrap();
    assert!(again.done && again.inspected == 0);
    assert_eq!(
        conn.get::<_, String>(format!("{prefix}version"))
            .await
            .unwrap(),
        "0004"
    );
    assert!(
        !conn
            .exists::<_, bool>(format!("{prefix}upgrade"))
            .await
            .unwrap()
    );
    let db = RedisBackend::connect(cfg.clone()).await.unwrap();
    let rows = db
        .list_due_schedules(DueSchedules::new(db.now().await.unwrap()))
        .await
        .unwrap();
    assert_eq!(rows.len(), 34);
    assert!(rows.iter().all(|s| s.def.id != "cb"));
    cutover::declare(&db).await;
    if let Some(source) = &legacy {
        for op in ["list_schedules", "claim"] {
            assert_eq!(
                legacy_dispatch(&cfg, source, op).await,
                json!({"error":"invalid_state_transition"})
            );
        }
    }
    cutover::verify_dispatch(&RedisBackend::connect(cfg).await.unwrap()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires test Redis"]
async fn c83_step_cleanup_and_replay() {
    use redis::AsyncCommands;
    let cfg = RedisConfig {
        url: std::env::var("JOBLOOM_TEST_REDIS_URL").expect("set JOBLOOM_TEST_REDIS_URL"),
        key_prefix: format!("step-{}", Uuid::new_v4().simple()),
        ..Default::default()
    };
    let db = Arc::new(RedisBackend::connect(cfg.clone()).await.unwrap());
    let peer = Arc::new(RedisBackend::connect(cfg.clone()).await.unwrap());
    let ids = support::cleanup_steps(db, peer).await;
    let mut conn = redis::Client::open(cfg.url.as_str())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    for id in ids {
        assert!(
            !conn
                .exists::<_, bool>(format!("{}:v1/steps:{id}", cfg.key_prefix))
                .await
                .unwrap()
        );
    }
}

#[tokio::test]
#[ignore = "requires test Redis"]
async fn c88_step_layout_barrier() {
    use jobloom::OpsReader;
    use redis::AsyncCommands;
    use serde_json::json;
    let cfg = RedisConfig {
        url: std::env::var("JOBLOOM_TEST_REDIS_URL").expect("set JOBLOOM_TEST_REDIS_URL"),
        key_prefix: format!("step-upgrade-{}", Uuid::new_v4().simple()),
        ..Default::default()
    };
    let p = format!("{}:v1/", cfg.key_prefix);
    let mut conn = redis::Client::open(cfg.url.as_str())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let job = json!({"id":"j","job_type":"fetch","queue":"default","status":"completed",
        "payload_json":"{}","priority":0,"attempts":1,"max_attempts":3,"fencing_token":"9007199254740993",
        "created_at":1000,"updated_at":1000,"run_at":1000,"started_at":1000,"finished_at":1000}).to_string();
    redis::pipe()
        .atomic()
        .set(format!("{p}version"), "0003")
        .ignore()
        .set(format!("{p}initialized"), "1")
        .ignore()
        .hset(format!("{p}jobs"), "j", &job)
        .ignore()
        .query_async::<()>(&mut conn)
        .await
        .unwrap();
    assert_eq!(
        RedisBackend::connect(cfg.clone())
            .await
            .err()
            .unwrap()
            .code(),
        "invalid_state_transition"
    );
    assert_eq!(
        conn.get::<_, String>(format!("{p}version")).await.unwrap(),
        "0003"
    );
    for _ in 0..2 {
        let page = RedisBackend::upgrade_storage(&cfg, 16).await.unwrap();
        assert!(page.done && page.version == "0004" && page.inspected == 0);
    }
    let store = RedisBackend::connect(cfg).await.unwrap();
    assert_eq!(
        store.get_job("j").await.unwrap().fencing_token,
        9_007_199_254_740_993
    );
    assert_eq!(
        conn.hget::<_, _, String>(format!("{p}jobs"), "j")
            .await
            .unwrap(),
        job
    );
    let timeline = store.list_job_steps("j").await.unwrap();
    assert!(timeline.present && timeline.steps.is_empty());
    assert!(!conn.exists::<_, bool>(format!("{p}steps:j")).await.unwrap());
}
