//! C42: fresh queues isolate each vector; A and B are guarded by work
//! on a separate queue. Priority makes the order independent of Job IDs.
use super::*;
use serde::Deserialize;

#[derive(Deserialize)]
struct Corpus {
    shapes: Vec<String>,
    limit: usize,
    mixed: Mixed,
    reopen: Reopen,
}

#[derive(Deserialize)]
struct Mixed {
    keys: [String; 2],
    per_key: Vec<usize>,
    winner: String,
    max_calls: usize,
}

#[derive(Deserialize)]
struct Reopen {
    head: usize,
    tail: usize,
    other_keys: usize,
    priorities: [i32; 4],
}

fn filler(queue: &str, count: usize) -> impl Iterator<Item = EnqueueRequest> + '_ {
    (0..count).map(move |n| resource(queue, &format!("tail-{n}"), -1))
}

pub(super) async fn mixed_and_reopened(f: &Fixture, raw: serde_json::Value) {
    let spec: Corpus = serde_json::from_value(raw).unwrap();
    let b = &f.store;
    let mixed = &spec.mixed;
    for key in &mixed.keys {
        b.set_resource_limit(ResourceLimitRequest::new(key).max_concurrency(1))
            .await
            .unwrap();
        b.enqueue(resource("holders", key, 0)).await.unwrap();
    }
    let holders = b
        .claim(ClaimRequest {
            lease_duration_ms: 120_000,
            ..queue_claim("holders", 2)
        })
        .await
        .unwrap();
    assert_eq!(holders.len(), 2);
    for shape in &spec.shapes {
        for &size in &mixed.per_key {
            for grouped in [false, true] {
                let queue = format!("{shape}-{size}-{grouped}");
                let mut jobs = (0..size * 2)
                    .map(|n| {
                        let key = &mixed.keys[if grouped { n / size } else { n % 2 }];
                        resource(&queue, key, (size * 2 - n) as i32)
                    })
                    .collect::<Vec<_>>();
                jobs.push(resource(&queue, &mixed.winner, 0));
                if size > spec.reopen.head {
                    jobs.extend(filler(&queue, spec.reopen.other_keys));
                }
                let count = jobs.len();
                seed_window(b, &queue, jobs, shape == "run").await;
                let mut winner = None;
                for call in 1..=mixed.max_calls {
                    let mut claims = b.claim(queue_claim(&queue, spec.limit)).await.unwrap();
                    assert!(claims.len() <= spec.limit);
                    if !claims.is_empty() {
                        eprintln!("C42 {:?} {queue}: winner on call {call}", b.mode());
                        winner = claims.pop();
                        break;
                    }
                }
                let owner = winner.unwrap_or_else(|| panic!("closed A and B hid C in {queue}"));
                assert_eq!(owner.job.concurrency_key.as_ref(), Some(&mixed.winner));
                assert_eq!(owner.job.run_id.is_some(), shape == "run");
                let stats = b
                    .queue_stats()
                    .await
                    .unwrap()
                    .into_iter()
                    .find(|s| s.queue == queue)
                    .unwrap();
                assert_eq!((stats.pending, stats.running), (count as u64 - 1, 1));
                b.complete(&owner.lease(), None).await.unwrap();
            }
        }
    }
    for change in ["type", "run", "due", "insert"] {
        reopened(f, &spec, change).await;
    }
    for holder in holders {
        b.complete(&holder.lease(), None).await.unwrap();
    }
}

async fn reopened(f: &Fixture, spec: &Corpus, change: &str) {
    let b = &f.store;
    let control = b.governance_store().unwrap();
    let Reopen {
        head,
        tail,
        other_keys,
        priorities: [high, middle, low, last],
    } = spec.reopen;
    let queue = format!("gap-{change}");
    let key = &spec.mixed.keys[0];
    let c = resource(&queue, &spec.mixed.winner, last);
    let mut batch = vec![resource(&queue, key, high); head];
    batch.extend(vec![resource(&queue, key, low); tail]);
    batch.push(c.clone());
    batch.extend(filler(&queue, other_keys));
    b.enqueue_batch(batch).await.unwrap();
    let filter = ClaimRequest {
        accepted_job_types: Some(vec!["fetch".into(), "priority".into()]),
        ..queue_claim(&queue, spec.limit)
    };
    let mut x = EnqueueRequest {
        queue: queue.clone(),
        priority: Priority(middle),
        ..EnqueueRequest::new("priority", json!({}))
    };
    let mut paused = None;
    match change {
        "type" => {
            x.concurrency_key = Some("X".into());
            control.pause_job_type(&queue, "priority").await.unwrap();
            b.enqueue(x.clone()).await.unwrap();
        }
        "run" => {
            let mut req = SubmitRunRequest::new("priority", vec![item("priority", middle)]);
            req.queue = queue.clone();
            let id = b.submit_run(req).await.unwrap().id;
            b.pause_run(&id).await.unwrap();
            paused = Some(id);
        }
        "due" => {
            x.concurrency_key = Some("X".into());
            x.run_at = Some(f.now().await + Duration::milliseconds(900));
            b.enqueue(x.clone()).await.unwrap();
        }
        "insert" => {}
        _ => unreachable!(),
    }
    if let Some(first) = b.claim(filter.clone()).await.unwrap().pop() {
        assert_eq!(first.job.concurrency_key.as_ref(), Some(&spec.mixed.winner));
        b.complete(&first.lease(), None).await.unwrap();
        b.enqueue(c).await.unwrap();
    }
    match change {
        "type" => {
            control.resume_job_type(&queue, "priority").await.unwrap();
        }
        "run" => {
            b.resume_run(paused.as_deref().unwrap()).await.unwrap();
        }
        "due" => f.reach(x.run_at.unwrap()).await,
        "insert" => {
            b.enqueue(x.clone()).await.unwrap();
        }
        _ => unreachable!(),
    }
    let owner = b
        .claim(filter)
        .await
        .unwrap()
        .pop()
        .unwrap_or_else(|| panic!("{change} did not expose X"));
    assert_eq!(
        (
            &*owner.job.job_type,
            owner.job.priority,
            owner.job.concurrency_key.as_ref()
        ),
        ("priority", Priority(middle), x.concurrency_key.as_ref()),
        "{change}"
    );
    b.complete(&owner.lease(), None).await.unwrap();
}
