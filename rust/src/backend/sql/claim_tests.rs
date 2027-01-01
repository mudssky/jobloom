//! Count real statements, not inferred query shapes. The task-local counter
//! excludes setup, BEGIN/COMMIT, and unrelated work in concurrent tests.
use std::cell::Cell;

use super::*;
use crate::{Priority, ResourceLimitRequest, ResourceLimitStore};

tokio::task_local! {
    static STATEMENTS: Cell<usize>;
    static CANDIDATES: Cell<usize>;
    static KEY_LOOKUPS: Cell<usize>;
}

pub(super) fn candidate_page(count: usize) {
    let _ = CANDIDATES.try_with(|n| n.set(n.get() + count));
}

pub(super) fn key_lookup() {
    let _ = KEY_LOOKUPS.try_with(|n| n.set(n.get() + 1));
}

pub(super) fn statement() {
    super::super::finish_tests::statement();
    let _ = STATEMENTS.try_with(|n| n.set(n.get() + 1));
}

async fn count<D: Database>(store: &SqlBackend<D>) -> usize {
    STATEMENTS
        .scope(Cell::new(0), async {
            let claims = store.claim(ClaimRequest::new("one")).await.unwrap();
            assert_eq!(claims.len(), 1);
            STATEMENTS.with(Cell::get)
        })
        .await
}

async fn many_keys<D: Database>(store: SqlBackend<D>, bound: usize) {
    let requests = (0..170)
        .map(|n| EnqueueRequest {
            priority: Priority(170 - n),
            concurrency_key: Some(format!("resource:{n}")),
            ..EnqueueRequest::new("fetch", serde_json::json!({}))
        })
        .collect();
    store.enqueue_batch(requests).await.unwrap();
    let unconfigured = count(&store).await;
    for key in 1..=8 {
        store
            .set_resource_limit(
                ResourceLimitRequest::new(format!("resource:{key}")).max_concurrency(1),
            )
            .await
            .unwrap();
    }
    let capped = count(&store).await;
    eprintln!(
        "{:?} 170 resource keys, limit=1: {unconfigured} statements without limits, {capped} with caps",
        store.mode()
    );
    assert!(unconfigured <= bound);
    assert!(capped <= bound + 1);
    measure_windows(&store).await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_batches_resource_guards() {
    let db = SqliteBackend::connect(crate::SqliteConfig {
        dsn: "sqlite::memory:".into(),
        auto_migrate: true,
        ..Default::default()
    })
    .await
    .unwrap();
    many_keys(db, 8).await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a disposable JOBLOOM_TEST_PG_DSN"]
async fn postgres_batches_resource_guards() {
    let db = PostgresBackend::connect(crate::PostgresConfig {
        dsn: std::env::var("JOBLOOM_TEST_PG_DSN").expect("disposable PG"),
        naming: crate::DatabaseNamingConfig {
            schema: Some(format!("guard_{}", Uuid::new_v4().simple())),
            ..Default::default()
        },
        auto_migrate: true,
        ..Default::default()
    })
    .await
    .unwrap();
    many_keys(db, 16).await;
}

// C42 companion: count actual candidates across every discovery stream,
// including both exclusion probes past a long A and then a long B.
async fn measure_windows<D: Database>(store: &SqlBackend<D>) {
    let cases: Value = serde_json::from_slice(
        &std::fs::read("../spec/v1/conformance/claim-windows.json").unwrap(),
    )
    .unwrap();
    let budget = cases["candidate_budget"].as_u64().unwrap() as usize;
    let limits = store.governance_store().unwrap();
    for key in ["A", "B"] {
        store
            .set_resource_limit(ResourceLimitRequest::new(key).max_concurrency(1))
            .await
            .unwrap();
        limits.cooldown_resource(key, 60_000).await.unwrap();
    }
    for (name, count, extras, grouped) in [
        ("few", 64, 0, false),
        ("many", 320, 27, false),
        ("grouped", 320, 27, true),
        ("full", 320, 64, true),
    ] {
        let row = |key: &str, priority| EnqueueRequest {
            queue: name.into(),
            concurrency_key: Some(key.into()),
            priority: Priority(priority),
            ..EnqueueRequest::new("fetch", serde_json::json!({}))
        };
        let mut batch = (0..count * 2)
            .map(|i| {
                let first = if grouped { i < count } else { i % 2 == 0 };
                row(if first { "A" } else { "B" }, count * 2 - i)
            })
            .collect::<Vec<_>>();
        batch.push(row("C", 0));
        batch.extend((0..extras).map(|n| row(&format!("tail-{n}"), -1)));
        store.enqueue_batch(batch).await.unwrap();
        let req = ClaimRequest {
            queue: name.into(),
            ..ClaimRequest::new("meter")
        };
        assert_eq!(req.candidate_budget(), budget);
        let (owner, candidates, lookups) = CANDIDATES
            .scope(
                Cell::new(0),
                KEY_LOOKUPS.scope(Cell::new(0), async {
                    let work = store.claim(req).await.unwrap().remove(0);
                    (
                        work,
                        CANDIDATES.with(Cell::get),
                        KEY_LOOKUPS.with(Cell::get),
                    )
                }),
            )
            .await;
        assert_eq!(owner.job.concurrency_key.as_deref(), Some("C"));
        assert!(candidates <= budget);
        assert_eq!(candidates, if name == "few" { 129 } else { 130 });
        assert!(lookups <= 24);
        eprintln!(
            "C42 {:?} {name}: candidates={candidates}, key seeks={lookups}, promoted=0",
            store.mode()
        );
        store.complete(&owner.lease(), None).await.unwrap();
    }
}

#[cfg(feature = "postgres")]
tokio::task_local! {
    static FINAL_GATE:Arc<tokio::sync::Barrier>;
}

#[cfg(feature = "postgres")]
pub(super) async fn before_final_gate_check() {
    if let Ok(barrier) = FINAL_GATE.try_with(Arc::clone) {
        barrier.wait().await;
        barrier.wait().await;
    }
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a disposable JOBLOOM_TEST_PG_DSN"]
async fn postgres_rechecks_exclusions_after_job_locks() {
    let cfg = crate::PostgresConfig {
        dsn: std::env::var("JOBLOOM_TEST_PG_DSN").expect("disposable PG"),
        naming: crate::DatabaseNamingConfig {
            schema: Some(format!("release_{}", Uuid::new_v4().simple())),
            ..Default::default()
        },
        auto_migrate: true,
        ..Default::default()
    };
    let store = PostgresBackend::connect(cfg.clone()).await.unwrap();
    let peer = PostgresBackend::connect(crate::PostgresConfig {
        auto_migrate: false,
        ..cfg
    })
    .await
    .unwrap();
    for queue in ["complete", "cooldown", "alternate"] {
        let row = |key: &str, priority| EnqueueRequest {
            queue: queue.into(),
            concurrency_key: Some(key.into()),
            priority: Priority(priority),
            ..EnqueueRequest::new("fetch", serde_json::json!({}))
        };
        let mut batch = if queue == "alternate" {
            // The gate reopened at assignment belongs to a skipped
            // alternate head, not to the original saturated prefix.
            store
                .set_resource_limit(ResourceLimitRequest::new("prefix").max_concurrency(1))
                .await
                .unwrap();
            store
                .governance_store()
                .unwrap()
                .cooldown_resource("prefix", 60_000)
                .await
                .unwrap();
            let mut batch = vec![row("prefix", 40); 256];
            batch.push(row(queue, 30));
            batch.extend((0..27).map(|i| row(&format!("tail-{i}"), -1)));
            batch
        } else {
            vec![row(queue, 30); 256]
        };
        batch.push(row("C", 10));
        let tail = store.enqueue_batch(batch).await.unwrap().pop().unwrap();
        store
            .set_resource_limit(ResourceLimitRequest::new(queue).max_concurrency(1))
            .await
            .unwrap();
        let (mut owner, mut deadline) = (None, None);
        if queue != "cooldown" {
            peer.enqueue(EnqueueRequest {
                queue: "other".into(),
                ..row(queue, 0)
            })
            .await
            .unwrap();
            owner = peer
                .claim(ClaimRequest {
                    queue: "other".into(),
                    ..ClaimRequest::new("holder")
                })
                .await
                .unwrap()
                .pop();
            assert!(owner.is_some());
        } else {
            deadline = Some(
                store
                    .governance_store()
                    .unwrap()
                    .cooldown_resource(queue, 800)
                    .await
                    .unwrap(),
            );
        }
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let request = ClaimRequest {
            queue: queue.into(),
            ..ClaimRequest::new("worker")
        };
        let claim = FINAL_GATE.scope(barrier.clone(), store.claim(request.clone()));
        let release = async {
            // C has won discovery, but its Attempt has not been inserted.
            barrier.wait().await;
            if let Some(work) = owner {
                if queue == "alternate" {
                    peer.cancel_job(&work.job.id).await.unwrap();
                } else {
                    peer.complete(&work.lease(), None).await.unwrap();
                }
            }
            if let Some(until) = deadline {
                while peer.now().await.unwrap() < until {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
            barrier.wait().await;
        };
        let (reserved, ()) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(claim, release)
        })
        .await
        .unwrap();
        assert!(
            reserved.unwrap().is_empty(),
            "{queue} reopened the high priority stream"
        );
        assert_eq!(peer.get_job(&tail.id).await.unwrap().attempts, 0);
        let first = store.claim(request).await.unwrap().remove(0);
        assert_eq!(first.job.concurrency_key.as_deref(), Some(queue));
        store.complete(&first.lease(), None).await.unwrap();
    }
}
