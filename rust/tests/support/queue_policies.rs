//! Drive the actual runtime selector and claim path. Each fresh selector
//! sees an isolated queue prefix, so even unclaimed backlogs cannot leak.
use super::*;
use serde_json::Value;
use std::time::Duration as Wall;
use tokio::sync::Notify;

fn vectors() -> Value {
    serde_json::from_slice(&std::fs::read("../spec/v1/conformance/queue-policies.json").unwrap())
        .unwrap()
}

fn plan(spec: &Value, case: &Value, prefix: &str) -> QueuePolicy {
    let mut policy = json!({"strategy":case["strategy"],"queues":spec["queues"]});
    if let Some(weights) = case.get("weights") {
        policy["weights"] = weights.clone();
    }
    let mut policy: QueuePolicy = serde_json::from_value(policy).unwrap();
    for queue in &mut policy.queues {
        *queue = format!("{prefix}{queue}");
    }
    policy
}

fn guarded() -> ClaimRequest {
    ClaimRequest {
        accepted_job_types: Some(vec!["fetch".into()]),
        ..claim("slot", 1)
    }
}

async fn fill(b: &Store, queue: &str, n: i32) {
    let jobs = (0..n)
        .map(|priority| EnqueueRequest {
            priority: Priority(priority),
            queue: queue.into(),
            ..job()
        })
        .collect();
    b.enqueue_batch(jobs).await.unwrap();
}

async fn turn(b: &Store, selector: &QueueSelector, probes: &mut Vec<String>) -> Option<ClaimedJob> {
    selector
        .claim_with(guarded(), &CancellationToken::new(), |req| {
            assert_eq!(req.limit, 1);
            assert_eq!(req.accepted_job_types, guarded().accepted_job_types);
            probes.push(req.queue.clone());
            b.claim(req)
        })
        .await
        .unwrap()
}

pub async fn c70_queue_priority_and_distribution(f: Fixture) {
    let spec = vectors();
    let b = &f.store;
    for entry in spec["invalid"].as_array().unwrap() {
        if let Ok(policy) = serde_json::from_value::<QueuePolicy>(entry.clone()) {
            error(QueueSelector::new(policy), "invalid_argument");
        }
    }
    for entry in [
        json!({"strategy":"strict","queues":["a"],"weights":null}),
        json!({"strategy":"strict","queues":["a"],"other":true}),
    ] {
        assert!(serde_json::from_value::<QueuePolicy>(entry).is_err());
    }
    let mut max = QueuePolicy {
        queues: (0..64).map(|n| format!("q{n}")).collect(),
        strategy: QueueStrategy::Weighted,
        weights: Some(vec![64; 64]),
    };
    assert_eq!(QueueSelector::new(max.clone()).unwrap().queues().len(), 64);
    max.queues.push("q64".into());
    max.weights.as_mut().unwrap().push(1);
    error(QueueSelector::new(max), "invalid_argument");
    let runtime = JobLoom::with_backend("slots", b.clone());
    let policy = plan(&spec, &spec["backlog"][2], "");
    for options in [
        RuntimeOptions {
            queue_policy: Some(policy.clone()),
            queue: "other".into(),
            ..Default::default()
        },
        RuntimeOptions {
            queue_policy: Some(policy),
            fair_queues: Some(vec!["other".into()]),
            ..Default::default()
        },
        RuntimeOptions {
            due_page_size: 65,
            ..Default::default()
        },
    ] {
        error(
            runtime.start_with(options, CancellationToken::new()).await,
            "invalid_argument",
        );
    }
    assert!(b.list_workers(Default::default()).await.unwrap().is_empty());

    let turns = spec["turns"].as_u64().unwrap() as usize;
    for case in spec["backlog"].as_array().unwrap() {
        let prefix = format!("{}-", case["strategy"].as_str().unwrap());
        let selector = QueueSelector::new(plan(&spec, case, &prefix)).unwrap();
        for name in selector.queues() {
            fill(b, name, turns as i32).await;
        }
        let mut used = [0; 3];
        for turn_id in 0..turns {
            let cycle = case["cycle"].as_array().unwrap();
            let expected = format!("{prefix}{}", cycle[turn_id % cycle.len()].as_str().unwrap());
            let i = selector
                .queues()
                .iter()
                .position(|q| *q == expected)
                .unwrap();
            let mut probes = Vec::new();
            let owner = turn(b, &selector, &mut probes).await.unwrap();
            assert_eq!(probes, std::slice::from_ref(&expected));
            assert_eq!(owner.job.queue, expected);
            assert_eq!(owner.job.priority, Priority(11 - used[i]));
            used[i] += 1;
            b.complete(&owner.lease(), None).await.unwrap();
        }
        assert_eq!(
            used,
            match case["strategy"].as_str().unwrap() {
                "strict" => [12, 0, 0],
                "round_robin" => [4, 4, 4],
                "weighted" => [6, 4, 2],
                _ => unreachable!(),
            }
        );
    }
    fill(b, "default", 3).await;
    for priority in (0..3).rev() {
        let owner = first(b).await;
        assert_eq!(owner.job.priority, Priority(priority));
        b.complete(&owner.lease(), None).await.unwrap();
    }
    // Legacy rotation keeps the old start ticket even after a fallback:
    // empty A -> B, then B again (not C).
    fill(b, "b", 2).await;
    fill(b, "c", 1).await;
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let stop = CancellationToken::new();
    let cancel = stop.clone();
    runtime
        .register_job("fetch", move |_, job| {
            tx.send(job.queue).unwrap();
            if job.priority == Priority(0) {
                cancel.cancel();
            }
            async { ExecutionResult::completed(None) }
        })
        .unwrap();
    timeout(
        Wall::from_secs(5),
        runtime.start_with(
            RuntimeOptions {
                fair_queues: Some(vec!["a".into(), "b".into(), "c".into()]),
                ..Default::default()
            },
            stop,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        (rx.try_recv().unwrap(), rx.try_recv().unwrap()),
        ("b".into(), "b".into())
    );
    assert!(rx.try_recv().is_err());
}

async fn block(f: &Fixture, queue: &str, hole: &str) -> Option<String> {
    let b = &f.store;
    let g = b.governance_store().unwrap();
    let mut req = EnqueueRequest {
        queue: queue.into(),
        ..job()
    };
    match hole {
        "empty" => return None,
        "queue_paused" => {
            g.pause_queue(queue).await.unwrap();
        }
        "type_paused" => {
            g.pause_job_type(queue, "fetch").await.unwrap();
        }
        "unsupported_type" => req.job_type = "unsupported".into(),
        "run_paused" => {
            let mut req = SubmitRunRequest::new("fetch", vec![item("idle", 1)]);
            req.queue = queue.into();
            let run = b.submit_run(req).await.unwrap();
            b.pause_run(&run.id).await.unwrap();
            return Some(members(b, &run.id).await.remove(0).id);
        }
        "saturated" | "cooldown" => {
            b.set_resource_limit(ResourceLimitRequest::new(queue).max_concurrency(1))
                .await
                .unwrap();
            req.concurrency_key = Some(queue.into());
            if hole == "saturated" {
                b.enqueue(req.clone()).await.unwrap();
                let lease = b
                    .claim(ClaimRequest {
                        queue: queue.into(),
                        ..claim("other", 1)
                    })
                    .await
                    .unwrap();
                assert_eq!(lease.len(), 1);
            } else {
                g.cooldown_resource(queue, 10_000).await.unwrap();
            }
        }
        "expired" => req.expires_at = Some(f.now().await + Duration::milliseconds(100)),
        _ => unreachable!(),
    }
    let row = b.enqueue(req).await.unwrap().job;
    if let Some(t) = row.expires_at {
        f.reach(t).await;
    }
    Some(row.id)
}

pub async fn c71_queue_holes_and_faults(f: Fixture) {
    let spec = vectors();
    let b = &f.store;
    for case in spec["holes"].as_array().unwrap() {
        let strategy = case["strategy"].as_str().unwrap();
        for hole in [
            "empty",
            "queue_paused",
            "type_paused",
            "unsupported_type",
            "run_paused",
            "saturated",
            "cooldown",
            "expired",
        ] {
            let prefix = format!("{strategy}-{hole}-");
            let selector = QueueSelector::new(plan(&spec, case, &prefix)).unwrap();
            let queues = selector.queues();
            let blocked = block(&f, &queues[0], hole).await;
            for queue in &queues[1..] {
                fill(b, queue, 4).await;
            }
            for expected in case["probes"].as_array().unwrap() {
                let mut probes = Vec::new();
                let claimed = turn(b, &selector, &mut probes).await.unwrap();
                assert_eq!(claimed.job.queue, *probes.last().unwrap());
                let got = probes
                    .iter()
                    .map(|s| s.strip_prefix(&prefix).unwrap())
                    .collect::<Vec<_>>();
                assert_eq!(&json!(got), expected, "{prefix}");
                b.complete(&claimed.lease(), None).await.unwrap();
            }
            if let Some(id) = blocked {
                assert_eq!(b.get_job(&id).await.unwrap().attempts, 0);
                assert!(history(b, &id).await.is_empty());
            }
        }
        for fault in ["all_empty", "failure", "lost_reply", "shutdown"] {
            let prefix = format!("{strategy}-{fault}-");
            let selector = QueueSelector::new(plan(&spec, case, &prefix)).unwrap();
            let queues = selector.queues();
            if fault != "all_empty" {
                for queue in &queues[1..] {
                    fill(b, queue, 1).await;
                }
            }
            let stop = CancellationToken::new();
            let cancel = &stop;
            let mut probes = Vec::new();
            let result = selector
                .claim_with(guarded(), &stop, |req| {
                    let index = probes.len();
                    probes.push(req.queue.clone());
                    async move {
                        if index == 1 && fault == "failure" {
                            return Err(JobLoomError::BackendUnavailable("probe".into()));
                        }
                        let owners = b.claim(req).await?;
                        if index == 0 && fault == "shutdown" {
                            cancel.cancel();
                        }
                        if index == 1 && fault == "lost_reply" {
                            assert_eq!(owners.len(), 1);
                            return Err(JobLoomError::OutcomeUnknown);
                        }
                        Ok(owners)
                    }
                })
                .await;
            let n = match fault {
                "failure" => {
                    error(result, "backend_unavailable");
                    2
                }
                "lost_reply" => {
                    error(result, "outcome_unknown");
                    2
                }
                "shutdown" => {
                    assert!(result.unwrap().is_none());
                    1
                }
                _ => {
                    assert!(result.unwrap().is_none());
                    3
                }
            };
            assert_eq!(probes, queues[..n]);
            if fault != "all_empty" {
                for (i, queue) in queues[1..].iter().enumerate() {
                    let rows = b
                        .list_jobs(JobFilter {
                            queue: Some(queue.clone()),
                            ..Default::default()
                        })
                        .await
                        .unwrap();
                    assert_eq!(rows.len(), 1);
                    assert_eq!(rows[0].attempts, u32::from(fault == "lost_reply" && i == 0));
                }
            }
        }
    }
}

pub async fn c72_shared_queue_tickets(f: Fixture) {
    let b = &f.store;
    let spec = vectors();
    let mut policy = plan(&spec, &spec["holes"][2], "");
    policy.weights = Some(vec![1, 1, 1]);
    let selector = QueueSelector::new(policy.clone()).unwrap();
    fill(b, "b", 1).await;
    fill(b, "c", 4).await;
    let (reserved, release) = (Notify::new(), Notify::new());
    let mut earlier = Vec::new();
    let mut newer = Vec::new();
    let stop = CancellationToken::new();
    let first = selector.claim_with(guarded(), &stop, |req| {
        let (waiting, go) = (&reserved, &release);
        let hold = req.queue == "a";
        earlier.push(req.queue.clone());
        async move {
            let result = b.claim(req).await?;
            if hold {
                assert!(result.is_empty());
                waiting.notify_one();
                go.notified().await;
            }
            Ok(result)
        }
    });
    let second = async {
        reserved.notified().await;
        let job = turn(b, &selector, &mut newer).await.unwrap();
        release.notify_one();
        job
    };
    let (late, early) = timeout(Wall::from_secs(5), async { tokio::join!(first, second) })
        .await
        .unwrap();
    let late = late.unwrap().unwrap();
    assert_eq!(
        (early.job.queue.as_str(), late.job.queue.as_str()),
        ("b", "c")
    );
    assert_eq!(earlier, ["a", "b", "c"]);
    assert_eq!(newer, ["b"]);
    let rows = b.list_jobs(Default::default()).await.unwrap();
    assert_eq!(
        rows.iter()
            .filter(|r| r.status == JobStatus::Running)
            .count(),
        2
    );
    for owner in [early, late] {
        b.complete(&owner.lease(), None).await.unwrap();
    }
    let app = JobLoom::with_backend("slots", b.clone());
    error(
        app.run_next(&selector, &stop).await,
        "registry_not_configured",
    );
    app.register_job("fetch", |_, job| async move {
        assert_eq!(job.queue, "c");
        ExecutionResult::completed(None)
    })
    .unwrap();
    assert_eq!(app.run_once("c", 1).await.unwrap(), 1);
    let mut probes = Vec::new();
    let next = turn(b, &selector, &mut probes).await.unwrap();
    assert_eq!(probes, ["c"]);
    b.complete(&next.lease(), None).await.unwrap();
    // No handlers means zero probes, not an unfiltered claim. Check the
    // actual worker advertisement also contains no repeated weight tickets.
    let empty = JobLoom::with_backend("idle", b.clone());
    let worker = empty.health().instance_id;
    policy.weights = Some(vec![3, 2, 1]);
    let halt = stop.clone();
    let task = tokio::spawn(async move {
        empty
            .start_with(
                RuntimeOptions {
                    queue_policy: Some(policy),
                    concurrency: 2,
                    poll_interval: Wall::from_millis(20),
                    ..Default::default()
                },
                halt,
            )
            .await
    });
    timeout(Wall::from_secs(5), async {
        loop {
            let rows = b.list_workers(Default::default()).await.unwrap();
            if let Some(row) = rows.iter().find(|r| r.worker_id == worker) {
                assert_eq!(row.queues, ["a", "b", "c"]);
                assert!(row.job_types.is_empty());
                break;
            }
            sleep(Wall::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    sleep(Wall::from_millis(60)).await;
    stop.cancel();
    task.await.unwrap().unwrap();
    assert_eq!(app.run_next(&selector, &stop).await.unwrap(), 0);
    assert_eq!(
        app.run_next(&selector, &CancellationToken::new())
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        app.run_next(&selector, &CancellationToken::new())
            .await
            .unwrap(),
        0
    );
}
