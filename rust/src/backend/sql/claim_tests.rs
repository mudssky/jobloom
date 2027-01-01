//! Count real statements, not inferred query shapes. The task-local counter
//! excludes setup, BEGIN/COMMIT, and unrelated work in concurrent tests.
use std::cell::Cell;

use super::*;
use crate::{Priority, ResourceLimitRequest, ResourceLimitStore};

tokio::task_local! {
    static STATEMENTS: Cell<usize>;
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
