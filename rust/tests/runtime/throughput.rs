use super::timed_loom;
use std::cell::Cell;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

use jobloom::*;
use serde_json::json;
use tokio::sync::{Barrier, Notify, mpsc};
use tokio::time::{sleep, timeout};

#[tokio::test(start_paused = true)]
async fn fair_rotation_skips_ineligible_work_and_preserves_priority() {
    let app = timed_loom();
    let stop = CancellationToken::new();
    let halt = stop.clone();
    let (sent, mut seen) = mpsc::unbounded_channel();
    let count = AtomicUsize::new(0);
    app.register_job("fetch", move |_, job| {
        sent.send(job.payload_json).unwrap();
        if count.fetch_add(1, Ordering::SeqCst) == 3 {
            halt.cancel();
        }
        async { ExecutionResult::completed(None) }
    })
    .unwrap();
    for (queue, priority, value) in [
        ("bulk", Priority::LOW, 3),
        ("bulk", Priority::URGENT, 1),
        ("quick", Priority::HIGH, 2),
        ("quick", Priority::LOW, 4),
    ] {
        app.enqueue("fetch", value)
            .unwrap()
            .queue(queue)
            .priority(priority)
            .send()
            .await
            .unwrap();
    }
    let other = app
        .enqueue("unsupported", 0)
        .unwrap()
        .queue("unknown")
        .send()
        .await
        .unwrap()
        .job;
    for queue in ["paused", "full"] {
        let mut req = SubmitRunRequest::new("fetch", vec![SubmitRunItem::new(json!(0)); 2]);
        req.queue = queue.into();
        let run = app.submit_run(req).await.unwrap();
        if queue == "paused" {
            app.backend().pause_run(&run.id).await.unwrap();
        } else {
            app.backend()
                .claim(ClaimRequest {
                    queue: queue.into(),
                    ..ClaimRequest::new("other")
                })
                .await
                .unwrap();
        }
    }
    let options = RuntimeOptions {
        fair_queues: Some(
            ["bulk", "quick", "paused", "unknown", "full", "empty"]
                .map(str::to_string)
                .into(),
        ),
        ..Default::default()
    };
    timeout(Duration::from_secs(1), app.start_with(options, stop))
        .await
        .unwrap()
        .unwrap();
    for expected in 1..=4 {
        assert_eq!(seen.try_recv().unwrap(), json!(expected));
    }
    assert!(seen.try_recv().is_err());
    assert_eq!(app.backend().get_job(&other.id).await.unwrap().attempts, 0);
}

#[tokio::test(start_paused = true)]
async fn starting_positions_are_shared_across_free_slots_only() {
    let app = timed_loom();
    let release = Arc::new(Notify::new());
    let paused = release.clone();
    let (sent, mut seen) = mpsc::unbounded_channel();
    app.register_job("fetch", move |_, job| {
        let ready = paused.clone();
        sent.send(job.queue).unwrap();
        async move {
            ready.notified().await;
            ExecutionResult::completed(None)
        }
    })
    .unwrap();
    for name in ["a", "a", "b", "b"] {
        app.enqueue("fetch", 0)
            .unwrap()
            .queue(name)
            .send()
            .await
            .unwrap();
    }
    let stop = CancellationToken::new();
    let options = RuntimeOptions {
        fair_queues: Some(vec!["a".into(), "b".into()]),
        concurrency: 2,
        ..Default::default()
    };
    let worker = tokio::spawn({
        let app = app.clone();
        let halt = stop.clone();
        async move { app.start_with(options, halt).await }
    });
    timeout(Duration::from_secs(1), async {
        let first = seen.recv().await.unwrap();
        let second = seen.recv().await.unwrap();
        assert_ne!(first, second);
    })
    .await
    .unwrap();
    for row in app.backend().queue_stats().await.unwrap() {
        assert_eq!((row.running, row.pending), (1, 1));
    }
    stop.cancel();
    release.notify_waiters();
    worker.await.unwrap().unwrap();
}

#[tokio::test]
async fn invalid_rotation_never_starts_workers() {
    let app = JobLoom::memory();
    for names in [
        vec![],
        vec!["".into()],
        vec!["x".into(), "x".into()],
        (0..65).map(|i| i.to_string()).collect(),
    ] {
        let stop = CancellationToken::new();
        stop.cancel();
        let options = RuntimeOptions {
            fair_queues: Some(names),
            ..Default::default()
        };
        assert_eq!(
            app.start_with(options, stop).await.unwrap_err().code(),
            "invalid_argument"
        );
    }
}

fn req(index: usize) -> EnqueueRequest {
    EnqueueRequest {
        submission_id: Some(format!("r{index}")),
        ..EnqueueRequest::new("fetch", json!(index))
    }
}

#[tokio::test]
async fn chunk_pull_is_lazy_and_an_atomic_conflict_keeps_only_the_confirmed_prefix() {
    let app = JobLoom::memory();
    for size in [0, 1025] {
        assert!(app.enqueue_chunks(size, async || Ok(None)).is_err());
    }
    let reads = Cell::new(0);
    let mut source = [1, 2, 3, 1, 5].into_iter();
    let mut stream = app
        .enqueue_chunks(2, async || {
            reads.set(reads.get() + 1);
            Ok(source.next().map(req))
        })
        .unwrap();
    assert_eq!(reads.get(), 0);
    let first = stream.next().await.unwrap().unwrap();
    assert_eq!(first.len(), 2);
    assert_eq!(reads.get(), 2);
    assert_eq!(
        stream.next().await.unwrap().unwrap_err().code(),
        "already_exists"
    );
    assert!(stream.next().await.is_none());
    assert_eq!(reads.get(), 4);
    assert_eq!(app.backend().queue_stats().await.unwrap()[0].pending, 2);
    let mut more = 3..6;
    let mut stream = app
        .enqueue_chunks(2, async || Ok(more.next().map(req)))
        .unwrap();
    assert_eq!(stream.next().await.unwrap().unwrap().len(), 2);
    assert_eq!(stream.next().await.unwrap().unwrap().len(), 1);
    assert!(stream.next().await.is_none());
    assert_eq!(app.backend().queue_stats().await.unwrap()[0].pending, 5);
}

#[tokio::test(start_paused = true)]
async fn source_errors_cancellation_and_consumer_stop_never_read_ahead() {
    let app = JobLoom::memory();
    let mut n = 0;
    let mut stream = app
        .enqueue_chunks(3, async || {
            n += 1;
            if n == 2 {
                return Err(JobLoomError::InvalidArgument("input".into()));
            }
            Ok(Some(req(n)))
        })
        .unwrap();
    assert!(stream.next().await.unwrap().is_err());
    assert!(stream.next().await.is_none());
    assert_eq!(n, 2);
    let mut stream = app
        .enqueue_chunks(2, async || {
            n += 1;
            if n == 4 {
                std::future::pending::<()>().await;
            }
            Ok(Some(req(n)))
        })
        .unwrap();
    assert!(
        timeout(Duration::from_millis(10), stream.next())
            .await
            .is_err()
    );
    assert!(stream.next().await.is_none());
    assert!(app.backend().queue_stats().await.unwrap().is_empty());
    {
        let mut stream = app
            .enqueue_chunks(1, async || {
                n += 1;
                Ok(Some(req(n)))
            })
            .unwrap();
        assert_eq!(stream.next().await.unwrap().unwrap().len(), 1);
        // The consumer stops here instead of requesting a second chunk.
    }
    assert_eq!(n, 5);
}

fn cached() -> JobOptions {
    JobOptions {
        coalesce_cache: true,
        cache: CachePolicy {
            enabled: true,
            ttl_seconds: Some(20),
        },
        ..Default::default()
    }
}

async fn queued(app: &JobLoom, queue: &str) -> Job {
    app.enqueue("fetch", queue)
        .unwrap()
        .cache_key("v1:resource")
        .queue(queue)
        .send()
        .await
        .unwrap()
        .job
}

fn spawn(app: &JobLoom, queue: &'static str) -> tokio::task::JoinHandle<Result<usize>> {
    let app = app.clone();
    tokio::spawn(async move { app.run_once(queue, 1).await })
}

#[tokio::test(start_paused = true)]
async fn same_key_waiters_keep_their_leases_and_cancel_independently() {
    let app = timed_loom();
    let release = Arc::new(Notify::new());
    let wait = release.clone();
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    app.register_job_with_options("fetch", cached(), move |_, job| {
        observed.fetch_add(1, Ordering::SeqCst);
        let wait = wait.clone();
        async move {
            wait.notified().await;
            ExecutionResult::completed(Some(job.payload_json))
        }
    })
    .unwrap();
    let owner = queued(&app, "owner").await;
    let cancelled = queued(&app, "cancelled").await;
    let waiting = queued(&app, "waiting").await;
    let a = spawn(&app, "owner");
    tokio::task::yield_now().await;
    let b = spawn(&app, "cancelled");
    sleep(Duration::from_millis(30)).await;
    app.backend().cancel_job(&cancelled.id).await.unwrap();
    assert_eq!(b.await.unwrap().unwrap_err().code(), "fencing_mismatch");
    let c = spawn(&app, "waiting");
    sleep(Duration::from_millis(350)).await; // many 60 ms leases
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    for id in [&owner.id, &waiting.id] {
        let current = app.backend().get_job(id).await.unwrap();
        assert_eq!(current.status, JobStatus::Running);
        assert!(current.locked_until.unwrap() > app.backend().now().await.unwrap());
    }
    assert_eq!(
        app.backend()
            .cache_store()
            .unwrap()
            .cache_get("v1:resource")
            .await
            .unwrap(),
        None
    );
    release.notify_one();
    timeout(Duration::from_secs(1), async {
        for task in [a, c] {
            assert_eq!(task.await.unwrap().unwrap(), 1);
        }
    })
    .await
    .unwrap();
    for id in [&owner.id, &waiting.id] {
        let job = app.backend().get_job(id).await.unwrap();
        assert_eq!(job.result_json, Some(json!("owner")));
        assert_eq!(job.attempts, 1);
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn unsuccessful_fill_is_not_published_and_waiter_takes_over() {
    for cancel in [false, true] {
        let app = timed_loom();
        app.register_job_with_options("fetch", cached(), move |_, job| async move {
            if job.queue == "first" {
                sleep(Duration::from_millis(180)).await;
                return if cancel {
                    ExecutionResult::completed(Some(json!("stale")))
                } else {
                    ExecutionResult::failed("not cacheable")
                };
            }
            ExecutionResult::completed(Some(json!("fresh")))
        })
        .unwrap();
        let first = queued(&app, "first").await;
        let next = queued(&app, "next").await;
        let a = spawn(&app, "first");
        sleep(Duration::from_millis(30)).await;
        let b = spawn(&app, "next");
        sleep(Duration::from_millis(40)).await;
        if cancel {
            app.backend().cancel_job(&first.id).await.unwrap();
            assert_eq!(a.await.unwrap().unwrap_err().code(), "fencing_mismatch");
        } else {
            assert_eq!(a.await.unwrap().unwrap(), 1);
            assert_eq!(
                app.backend().get_job(&first.id).await.unwrap().status,
                JobStatus::Dead
            );
        }
        assert_eq!(b.await.unwrap().unwrap(), 1);
        assert_eq!(
            app.backend().get_job(&next.id).await.unwrap().result_json,
            Some(json!("fresh"))
        );
        assert_eq!(
            app.backend()
                .cache_store()
                .unwrap()
                .cache_get("v1:resource")
                .await
                .unwrap(),
            Some(json!("fresh"))
        );
    }
}

#[tokio::test(start_paused = true)]
async fn unrelated_disabled_and_unkeyed_fills_do_not_serialize() {
    for (enabled, coalesce, keys) in [
        (true, true, ["v1:a", "v1:b"]),
        (true, true, ["", ""]),
        (true, false, ["v1:a", "v1:a"]),
        (false, true, ["v1:a", "v1:a"]),
    ] {
        let app = timed_loom();
        let barrier = Arc::new(Barrier::new(2));
        let mut options = cached();
        options.coalesce_cache = coalesce;
        options.cache.enabled = enabled;
        app.register_job_with_options("fetch", options, move |_, _| {
            let barrier = barrier.clone();
            async move {
                barrier.wait().await;
                ExecutionResult::completed(Some(json!(1)))
            }
        })
        .unwrap();
        for key in keys {
            app.enqueue("fetch", 1)
                .unwrap()
                .cache_key(key)
                .send()
                .await
                .unwrap();
        }
        timeout(Duration::from_secs(1), async {
            let (a, b) = tokio::join!(app.run_once("default", 1), app.run_once("default", 1));
            assert_eq!((a.unwrap(), b.unwrap()), (1, 1));
        })
        .await
        .unwrap();
    }
}
