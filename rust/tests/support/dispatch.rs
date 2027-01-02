//! C57-C64 use live indexed pages and the actual reservation/commit path.
//! Memory advances an injected clock. Durable fixtures wait on store time.
use super::*;
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::time::Duration as Wall;

const REQUEST: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

fn target() -> EnqueueTarget {
    EnqueueTarget {
        payload_json: r#"{"page":1}"#.into(),
        ..EnqueueTarget::new("bulk", "fetch")
    }
}

fn dispatcher(f: &Fixture) -> JobLoom {
    JobLoom::with_backend("test", f.store.clone())
        .with_dispatch_policy("test", |_| true)
        .unwrap()
}

async fn tick(loom: &JobLoom, sweep: &mut ScheduleSweep) -> ScheduleTick {
    loom.scheduler_tick(sweep, 64, None, &CancellationToken::new())
        .await
        .unwrap()
}

async fn take(store: &Store) -> ClaimedJob {
    store
        .claim(ClaimRequest {
            queue: "bulk".into(),
            ..claim("worker", 1)
        })
        .await
        .unwrap()
        .pop()
        .unwrap()
}

pub async fn c57_enqueue_schedule_competition(f: Fixture) {
    let b = &f.store;
    let admin = dispatcher(&f);
    let interval = if f.clock.is_some() { 10 } else { 1 };
    let def = admin
        .declare_schedule(ScheduleDef::every("s", interval), target(), 0)
        .await
        .unwrap();
    let due = def.schedule.unwrap().next_run_at.unwrap();
    admin.pause_queue("bulk").await.unwrap();
    f.reach(due + Duration::milliseconds(if f.clock.is_some() { 25_000 } else { 2_100 }))
        .await;
    // Neither actor can enter dispatch until both have actually observed
    // the same private definition; no callback or Worker is registered.
    let barrier = Arc::new(std::sync::Barrier::new(2));
    let node = || {
        let gate = barrier.clone();
        JobLoom::with_backend("dispatcher", b.clone())
            .with_dispatch_policy("test", move |request| {
                if matches!(
                    request,
                    DispatchAuthorization::Schedule {
                        action: DispatchAction::Automatic,
                        ..
                    }
                ) {
                    tokio::task::block_in_place(|| gate.wait());
                }
                true
            })
            .unwrap()
    };
    let (a, c) = (node(), node());
    let (left, right) = race(
        async move { tick(&a, &mut ScheduleSweep::default()).await },
        async move { tick(&c, &mut ScheduleSweep::default()).await },
    )
    .await;
    assert_eq!((left.claim_requests, right.claim_requests), (1, 1));
    assert_eq!(left.dispatched + right.dispatched, 1);
    assert_eq!(
        tick(&admin, &mut ScheduleSweep::default()).await.dispatched,
        0
    );
    assert!(
        b.claim(ClaimRequest {
            queue: "bulk".into(),
            ..claim("a", 1)
        })
        .await
        .unwrap()
        .is_empty()
    );
    admin.resume_queue("bulk").await.unwrap();
    let work = take(b).await;
    assert_eq!(work.job.payload_json, json!({"page":1}));
    assert_eq!(
        (work.job.priority, work.job.max_attempts),
        (Priority::NORMAL, 3)
    );
    b.fail_or_retry(&work.lease(), None, "job failure".into(), None)
        .await
        .unwrap();
    let delivery = admin
        .list_schedule_deliveries("s", Page::default())
        .await
        .unwrap();
    assert_eq!(delivery.len(), 1);
    assert_eq!(delivery[0].job_id, work.job.id);
    assert_eq!(
        (
            delivery[0].revision,
            delivery[0].scheduled_for,
            delivery[0].outcome,
            delivery[0].job_status
        ),
        (
            1,
            Some(due),
            DeliveryOutcome::Enqueued,
            Some(JobStatus::Dead)
        )
    );
    let after = b.get_schedule("s").await.unwrap();
    assert_eq!(
        after.next_run_at,
        Some(due + Duration::seconds((interval * 3) as i64))
    );
    assert_eq!(
        (
            after.last_status,
            after.consecutive_failures,
            after.running_run_id
        ),
        (Some(ScheduleRunStatus::Completed), 0, None)
    );
    let runs = b.list_schedule_runs("s", Default::default()).await.unwrap();
    assert_eq!(runs.len(), 1);
    assert_eq!(
        (runs[0].status, runs[0].locked_until),
        (ScheduleRunStatus::Completed, None)
    );
    assert_eq!(b.list_jobs(Default::default()).await.unwrap().len(), 1);
}

pub async fn c58_idle_leader_and_expired_dispatch(f: Fixture) {
    let b = &f.store;
    let d = b.dispatch_store().unwrap();
    let app = dispatcher(&f);
    let mut def = ScheduleDef::every("leader", 10);
    def.mode = ScheduleMode::Leader;
    let due = f.now().await + Duration::milliseconds(1400);
    let observed = d.declare_schedule(def, target(), 0, due).await.unwrap();
    let stop = CancellationToken::new();
    let supervisor = tokio::spawn({
        let app = app.clone();
        let stop = stop.clone();
        async move {
            app.start_with(
                RuntimeOptions {
                    concurrency: 0,
                    enqueue_leader: true,
                    scheduler_interval: Wall::from_millis(100),
                    leader_ttl: Wall::from_millis(500),
                    ..Default::default()
                },
                stop,
            )
            .await
        }
    });
    timeout(Wall::from_secs(3), async {
        while app.health().leadership != LeadershipState::Leader {
            sleep(Wall::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let first_holder = app.health().instance_id;
    // The initial term in a fresh authority is generation 1. Stay idle
    // for longer than one TTL while the independent keeper renews it.
    for _ in 0..3 {
        if f.clock.is_some() {
            f.advance(200).await;
        }
        sleep(Wall::from_millis(205)).await;
    }
    let locks = b.leader_lock().unwrap();
    assert!(
        locks
            .try_acquire("scheduler", "competitor", 3000)
            .await
            .unwrap()
            .is_none()
    );
    assert!(b.list_jobs(Default::default()).await.unwrap().is_empty());
    stop.cancel();
    supervisor.await.unwrap().unwrap();
    // Drive a second term explicitly to retain its actual first-tick
    // proof. Let it expire without a graceful release. On the injected
    // clock equality itself must reject the old holder, before takeover.
    let first = locks
        .try_acquire("scheduler", &first_holder, 300)
        .await
        .unwrap()
        .unwrap();
    let mut sweep = ScheduleSweep::default();
    for _ in 0..2 {
        let idle = app
            .scheduler_tick(&mut sweep, 64, Some(&first), &CancellationToken::new())
            .await
            .unwrap();
        assert_eq!((idle.due_page_requests, idle.due_rows), (1, 0));
        f.advance(5).await;
    }
    let ttl = (due - f.now().await).num_milliseconds().max(500);
    let renewed = locks.renew(&first, ttl).await.unwrap().unwrap();
    f.reach(first.expires_at).await;
    assert!(
        locks
            .try_acquire("scheduler", "competitor", 3000)
            .await
            .unwrap()
            .is_none()
    );
    f.reach(renewed.expires_at).await;
    let next = due + Duration::seconds(10);
    let old =
        DispatchRequest::automatic(&observed, first_holder, next, Some(first.generation)).unwrap();
    error(d.dispatch_schedule(old.clone()).await, "fencing_mismatch");
    let current = locks
        .try_acquire("scheduler", "competitor", 3000)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(current.generation, first.generation + 1);
    error(d.dispatch_schedule(old).await, "fencing_mismatch");
    assert_eq!(
        b.get_schedule("leader").await.unwrap().next_run_at,
        Some(due)
    );
    let fresh = DispatchRequest::automatic(&observed, "competitor", next, Some(current.generation))
        .unwrap();
    assert_eq!(
        d.dispatch_schedule(fresh).await.unwrap().outcome,
        DeliveryOutcome::Enqueued
    );
    assert_eq!(
        b.get_schedule("leader").await.unwrap().next_run_at,
        Some(next)
    );
    assert_eq!(b.list_jobs(Default::default()).await.unwrap().len(), 1);
    assert!(locks.release(&current).await.unwrap());
    release_last_binding(b).await;
}

async fn release_last_binding(b: &Store) {
    let app = JobLoom::with_backend("callback-only", b.clone());
    let mut def = ScheduleDef::every("last", 60);
    def.mode = ScheduleMode::Leader;
    app.register_schedule(def, || async { Ok(None) })
        .await
        .unwrap();
    let stop = CancellationToken::new();
    let halt = stop.clone();
    let owner = app.clone();
    let task = tokio::spawn(async move {
        owner
            .start_with(
                RuntimeOptions {
                    concurrency: 0,
                    scheduler_interval: Wall::from_millis(50),
                    leader_ttl: Wall::from_secs(10),
                    ..Default::default()
                },
                halt,
            )
            .await
    });
    // Shorter than TTL, and no movement at all of Memory's store clock:
    // success requires explicit release, not expiry or runtime shutdown.
    timeout(Wall::from_secs(3), async {
        while app.health().leadership != LeadershipState::Leader {
            sleep(Wall::from_millis(10)).await;
        }
        app.unregister_schedule("last", 1).await.unwrap();
        while app.health().leadership != LeadershipState::Single {
            sleep(Wall::from_millis(10)).await;
        }
        assert!(
            b.leader_lock()
                .unwrap()
                .try_acquire("scheduler", "successor", 1000)
                .await
                .unwrap()
                .is_some()
        );
        assert!(!task.is_finished());
    })
    .await
    .unwrap();
    stop.cancel();
    task.await.unwrap().unwrap();
}

pub async fn c59_manual_delivery_identity(f: Fixture) {
    let app = dispatcher(&f);
    let mut def = ScheduleDef::every("s", 10);
    def.mode = ScheduleMode::Leader;
    let row = app.declare_schedule(def, target(), 0).await.unwrap();
    let next = row.schedule.unwrap().next_run_at;
    app.set_schedule_paused("s", 1, true).await.unwrap();
    let fire =
        |actor: JobLoom| async move { actor.dispatch_schedule_now("s", 2, REQUEST).await.unwrap() };
    let (left, right) = race(fire(app.clone()), fire(dispatcher(&f))).await;
    assert_eq!((&left.id, &left.job_id), (&right.id, &right.job_id));
    assert_eq!(left.id, format!("srun_{REQUEST}"));
    assert_eq!(left.scheduled_for, None);
    let owner = take(&f.store).await;
    assert_eq!(owner.job.id, left.job_id);
    let again = fire(app.clone()).await;
    assert_eq!(
        (again.job_id, again.job_status),
        (left.job_id, Some(JobStatus::Running))
    );
    let other = app
        .dispatch_schedule_now("s", 2, "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
        .await
        .unwrap();
    assert_eq!(take(&f.store).await.job.id, other.job_id);
    let state = f.store.get_schedule("s").await.unwrap();
    assert_eq!(
        (state.next_run_at, state.running_run_id, state.paused),
        (next, None, true)
    );
    assert_eq!(
        app.list_schedule_deliveries("s", Default::default())
            .await
            .unwrap()
            .len(),
        2
    );
    app.declare_schedule(ScheduleDef::every("foreign", 5), target(), 0)
        .await
        .unwrap();
    error(
        app.dispatch_schedule_now("foreign", 1, REQUEST).await,
        "already_exists",
    );
    app.set_schedule_paused("s", 2, false).await.unwrap();
    error(
        app.dispatch_schedule_now("s", 2, REQUEST).await,
        "invalid_state_transition",
    );
    error(
        app.dispatch_schedule_now("s", 3, REQUEST).await,
        "already_exists",
    );
    assert_eq!(
        f.store.list_jobs(Default::default()).await.unwrap().len(),
        2
    );
    // A manual identity is protected only while its finished receipt is
    // retained. A single shared target keeps the test backlog bounded.
    let mut keyed = target();
    keyed.dedup_key = Some("trim".into());
    app.declare_schedule(ScheduleDef::every("trim", 60), keyed, 0)
        .await
        .unwrap();
    for n in 0..=100 {
        let receipt = app
            .dispatch_schedule_now("trim", 1, &format!("{n:032x}"))
            .await
            .unwrap();
        assert_eq!(
            receipt.outcome,
            if n == 0 {
                DeliveryOutcome::Enqueued
            } else {
                DeliveryOutcome::Deduplicated
            }
        );
    }
    let rows = app
        .list_schedule_deliveries(
            "trim",
            Page {
                limit: 101,
                before: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(rows.len(), 100);
    assert!(rows.iter().all(|row|row.outcome==DeliveryOutcome::Deduplicated && row.job_id==rows[0].job_id));
    assert_eq!(
        f.store.list_jobs(Default::default()).await.unwrap().len(),
        3
    );
}

pub async fn c60_delivery_dedup_binding(f: Fixture) {
    let b = &f.store;
    let d = b.dispatch_store().unwrap();
    let now = f.now().await;
    let future = now + Duration::seconds(20);
    let j = b
        .enqueue(EnqueueRequest {
            queue: "bulk".into(),
            priority: Priority::LOW,
            run_at: Some(future),
            payload_json: json!({"page":2}),
            ..keyed("shared")
        })
        .await
        .unwrap()
        .job;
    let mut member = item("m", 0);
    member.dedup_key = Some("member".into());
    let mut run = SubmitRunRequest::new("fetch", vec![member]);
    run.queue = "bulk".into();
    b.submit_run(run).await.unwrap();
    b.enqueue(EnqueueRequest {
        queue: "bulk".into(),
        expires_at: Some(now + Duration::milliseconds(300)),
        ..keyed("expired")
    })
    .await
    .unwrap();
    let due = now + Duration::milliseconds(500);
    let mut observed = Vec::new();
    for (id, key, kind) in [
        ("s", "shared", "fetch"),
        ("other", "shared", "convert"),
        ("run", "member", "fetch"),
        ("old", "expired", "fetch"),
    ] {
        observed.push(
            d.declare_schedule(
                ScheduleDef::every(id, 10),
                EnqueueTarget {
                    dedup_key: Some(key.into()),
                    job_type: kind.into(),
                    ..target()
                },
                0,
                due,
            )
            .await
            .unwrap(),
        );
    }
    f.reach(due).await;
    for row in observed {
        let req = DispatchRequest::automatic(&row, "dispatch", due + Duration::seconds(10), None)
            .unwrap();
        let result = d.dispatch_schedule(req).await;
        if row.def.id == "s" {
            let hit = result.unwrap();
            assert_eq!(hit.outcome, DeliveryOutcome::Deduplicated);
            assert_eq!(hit.job_id, j.id);
        } else {
            error(result, "already_exists");
            assert_eq!(
                b.get_schedule(&row.def.id).await.unwrap().next_run_at,
                Some(due)
            );
            assert!(
                b.list_schedule_runs(&row.def.id, Default::default())
                    .await
                    .unwrap()
                    .is_empty()
            );
        }
    }
    let unchanged = b.get_job(&j.id).await.unwrap();
    assert_eq!(
        (
            unchanged.priority,
            unchanged.run_at,
            unchanged.payload_json,
            unchanged.attempts
        ),
        (Priority::LOW, future, json!({"page":2}), 0)
    );
    assert_eq!(b.list_jobs(Default::default()).await.unwrap().len(), 3);
}

pub async fn c61_retire_recreate_and_stale_tick(f: Fixture) {
    let b = &f.store;
    let d = b.dispatch_store().unwrap();
    let app = dispatcher(&f);
    let due = f.now().await + Duration::milliseconds(800);
    let mut requests = Vec::new();
    for id in ["before", "after", "race"] {
        let first = ScheduleDef::every(id, 2);
        d.declare_schedule(first, target(), 0, due + Duration::seconds(1))
            .await
            .unwrap();
        let def = ScheduleDef::every(id, 1);
        let old = d
            .declare_schedule(def.clone(), target(), 1, due)
            .await
            .unwrap();
        assert_eq!(old.revision, 2);
        assert_eq!(
            app.set_schedule_paused(id, 2, true).await.unwrap().revision,
            3
        );
        assert_eq!(
            app.set_schedule_paused(id, 3, true).await.unwrap().revision,
            3
        );
        let retired = app.unregister_schedule(id, 3).await.unwrap();
        assert!(retired.deleted && retired.schedule.is_none() && retired.queue.is_none());
        error(
            app.declare_schedule(def.clone(), target(), 0).await,
            "invalid_state_transition",
        );
        let fresh = d.declare_schedule(def, target(), 4, due).await.unwrap();
        assert_eq!(
            (fresh.revision, fresh.enabled, fresh.paused),
            (5, true, false)
        );
        error(
            app.set_schedule_paused(id, 3, true).await,
            "invalid_state_transition",
        );
        requests.push((old, fresh));
    }
    f.reach(due).await;
    for (old, current) in requests {
        let id = &current.def.id;
        let next = due + Duration::seconds(5);
        error(
            d.dispatch_schedule(DispatchRequest::automatic(&old, "old", next, None).unwrap())
                .await,
            "invalid_state_transition",
        );
        let req = DispatchRequest::automatic(&current, "live", next, None).unwrap();
        let committed = match id.as_str() {
            "before" => {
                app.unregister_schedule(id, 5).await.unwrap();
                error(d.dispatch_schedule(req).await, "invalid_state_transition");
                false
            }
            "after" => {
                d.dispatch_schedule(req).await.unwrap();
                app.unregister_schedule(id, 5).await.unwrap();
                true
            }
            _ => {
                let (store, editor) = (b.clone(), app.clone());
                let (delivery, retirement) = race(
                    async move { store.dispatch_store().unwrap().dispatch_schedule(req).await },
                    async move { editor.unregister_schedule("race", 5).await },
                )
                .await;
                assert!(retirement.unwrap().deleted);
                match delivery {
                    Ok(_) => true,
                    Err(err) => {
                        assert_eq!(err.code(), "invalid_state_transition");
                        false
                    }
                }
            }
        };
        let tombstone = &app.list_schedule_definitions(Some(id)).await.unwrap()[0];
        assert_eq!((tombstone.deleted, tombstone.revision), (true, 6));
        let deliveries = app
            .list_schedule_deliveries(id, Default::default())
            .await
            .unwrap();
        assert_eq!(deliveries.len(), usize::from(committed));
        if let Some(delivery) = deliveries.first() {
            assert_eq!(
                b.get_job(&delivery.job_id).await.unwrap().status,
                JobStatus::Pending
            );
        }
    }
    assert!(b.list_schedules().await.unwrap().is_empty());
    let receipts = b
        .list_schedule_runs("race", Default::default())
        .await
        .unwrap();
    assert_eq!(
        b.list_jobs(Default::default()).await.unwrap().len(),
        1 + receipts.len()
    );
    f.advance(5).await;
    b.retention_store()
        .unwrap()
        .cleanup(RetentionPolicy {
            schedule_runs_ms: 1,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(
        app.list_schedule_deliveries("after", Default::default())
            .await
            .unwrap()
            .is_empty()
    );
    if let Some(clock) = &f.clock {
        clock.store(
            (due - Duration::minutes(5)).timestamp_millis(),
            Ordering::SeqCst,
        );
    }
    let recreated = app
        .declare_schedule(ScheduleDef::every("after", 1), target(), 6)
        .await
        .unwrap();
    assert!(recreated.schedule.unwrap().next_run_at.unwrap() > due);
    let (left, right) = (app.clone(), app.clone());
    let (change, retire) = race(
        async move { left.set_schedule_paused("after", 7, true).await },
        async move { right.unregister_schedule("after", 7).await },
    )
    .await;
    assert_eq!(usize::from(change.is_ok()) + usize::from(retire.is_ok()), 1);
    assert_eq!(
        change.err().or(retire.err()).unwrap().code(),
        "invalid_state_transition"
    );
}

pub async fn c62_callback_retirement_fence(f: Fixture) {
    let b = &f.store;
    let old = JobLoom::with_backend("old", b.clone());
    let fresh = dispatcher(&f);
    let def = ScheduleDef::every("cb", 1);
    let first = old
        .register_schedule(def.clone(), || async { panic!("old callback ran") })
        .await
        .unwrap();
    let same = old
        .register_schedule(def.clone(), || async { panic!("old callback ran") })
        .await
        .unwrap();
    assert_eq!((same.revision, same.next_run_at), (1, first.next_run_at));
    let active = b
        .claim_schedule_run(ScheduleClaim::manual("cb", "old"))
        .await
        .unwrap();
    error(
        fresh.unregister_schedule("cb", 1).await,
        "schedule_already_running",
    );
    b.finish_schedule_run(&active.lease(), ScheduleRunStatus::Completed, None, None)
        .await
        .unwrap();
    fresh.unregister_schedule("cb", 1).await.unwrap();
    let retired = timeout(Wall::from_secs(3), old.start(CancellationToken::new()))
        .await
        .expect("retired binding did not fail at startup");
    error(retired, "invalid_state_transition");
    error(
        old.register_schedule(def.clone(), || async { Ok(None) })
            .await,
        "invalid_state_transition",
    );
    error(
        fresh.declare_schedule(def.clone(), target(), 2).await,
        "invalid_state_transition",
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let fired = calls.clone();
    let rebound = fresh
        .register_schedule_with_revision(def, 2, move || {
            fired.fetch_add(1, Ordering::SeqCst);
            async { Ok(None) }
        })
        .await
        .unwrap();
    assert_eq!(rebound.revision, 3);
    let (started, notification) = tokio::sync::oneshot::channel();
    let stale = timeout(
        Wall::from_secs(3),
        old.start_with_started(
            old.default_runtime_options(),
            CancellationToken::new(),
            started,
        ),
    )
    .await
    .expect("recreated binding did not fail at startup")
    .unwrap_err();
    assert!(notification.await.is_err());
    assert_eq!(stale.code(), "invalid_state_transition");
    assert!(stale.to_string().contains("observed=3"));
    error(
        old.register_schedule(ScheduleDef::every("cb", 2), || async { Ok(None) })
            .await,
        "invalid_state_transition",
    );
    error(
        old.trigger_schedule_now("cb").await,
        "invalid_state_transition",
    );
    f.reach(rebound.next_run_at.unwrap()).await;
    assert_eq!(
        tick(&old, &mut ScheduleSweep::default()).await.dispatched,
        0
    );
    assert_eq!(
        tick(&fresh, &mut ScheduleSweep::default()).await.dispatched,
        1
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        b.list_schedule_runs("cb", Default::default())
            .await
            .unwrap()
            .len(),
        2
    );
    assert!(b.list_jobs(Default::default()).await.unwrap().is_empty());
}

#[cfg(feature = "http-service")]
async fn check_inventory(app: &JobLoom) {
    use http_body_util::{BodyExt, Empty};
    use tower::ServiceExt;
    let service = jobloom::ops::OpsService::new(app.clone());
    let req = http::Request::get("/api/v1/schedules")
        .body(Empty::<bytes::Bytes>::new())
        .unwrap();
    let response = service.oneshot(req).await.unwrap();
    assert_eq!(response.status(), 200);
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let doc: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(doc["schedules"].as_array().unwrap().len(), 4162);
}

pub async fn c63_due_cursor_ties_and_ineligible_page(f: Fixture) {
    let b = &f.store;
    let d = b.dispatch_store().unwrap();
    let app=JobLoom::with_backend("scheduler",b.clone()).with_dispatch_policy("test", |auth| {
        matches!(auth,DispatchAuthorization::Schedule{schedule,..} if schedule.id=="s0065")
    }).unwrap();
    let future = f.now().await + Duration::minutes(5);
    for i in 0..4096 {
        b.upsert_schedule(ScheduleDef::every(format!("f{i:04}"), 10), Some(future))
            .await
            .unwrap();
    }
    let due = f.now().await + Duration::seconds(2);
    let calls = Arc::new(AtomicUsize::new(0));
    for i in 0..66 {
        let id = format!("s{i:04}");
        let def = ScheduleDef::every(&id, 10);
        if (20..42).contains(&i) || i == 65 {
            d.declare_schedule(def, target(), 0, due).await.unwrap();
            continue;
        }
        b.upsert_schedule(def.clone(), Some(due)).await.unwrap();
        if i >= 42 {
            let calls = calls.clone();
            let stored = app
                .register_schedule(def, move || {
                    calls.fetch_add(1, Ordering::SeqCst);
                    async { Ok(None) }
                })
                .await
                .unwrap();
            assert_eq!(stored.next_run_at, Some(due));
            if i < 64 {
                b.claim_schedule_run(ScheduleClaim::manual(id, "active"))
                    .await
                    .unwrap();
            }
        }
    }
    f.reach(due).await;
    let mut sweep = ScheduleSweep::default();
    let a = tick(&app, &mut sweep).await;
    f.advance(1).await;
    let middle = tick(&app, &mut sweep).await;
    f.advance(1).await;
    let c = tick(&app, &mut sweep).await;
    eprintln!("C63 {:?}: {a:?}; {middle:?}; {c:?}", b.mode());
    for (p, count, success, reads, first, last) in [
        (&a, 64, 0, 1, "s0000", "s0063"),
        (&middle, 2, 2, 2, "s0064", "s0065"),
        (&c, 64, 0, 1, "s0000", "s0063"),
    ] {
        assert_eq!(
            (p.due_page_requests, p.due_rows, p.inspected, p.clock_reads),
            (1, count, count, reads)
        );
        assert_eq!((p.dispatched, p.claim_requests), (success, success));
        assert_eq!(
            (p.first_id.as_deref(), p.last_id.as_deref()),
            (Some(first), Some(last))
        );
    }
    assert_eq!(a.cutoff, middle.cutoff);
    assert!(c.cutoff > a.cutoff);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        app.list_schedule_deliveries("s0065", Default::default())
            .await
            .unwrap()
            .len(),
        1
    );
    let rows = b.list_schedules().await.unwrap();
    assert_eq!(rows.len(), 4162);
    assert!(
        rows[..4096]
            .iter()
            .all(|s| s.next_run_at == Some(future) && s.last_run_at.is_none())
    );
    assert!(rows[4096..4160].iter().all(|s| s.next_run_at == Some(due)));
    #[cfg(feature = "http-service")]
    check_inventory(&app).await;

    // Exact multiple: no eager second read. Move a future definition
    // behind the cursor; only the next sweep is allowed to discover it.
    b.upsert_schedule(ScheduleDef::every("f0000", 20), Some(due))
        .await
        .unwrap();
    let empty = tick(&app, &mut sweep).await;
    assert_eq!(
        (empty.due_page_requests, empty.due_rows, empty.clock_reads),
        (1, 0, 0)
    );
    let next = tick(&app, &mut sweep).await;
    assert_eq!(next.first_id.as_deref(), Some("f0000"));
    let fixture = &f;
    let has = |id: &'static str| async move {
        d.list_due_schedules(DueSchedules::new(fixture.now().await))
            .await
            .unwrap()
            .iter()
            .any(|s| s.def.id == id)
    };
    d.set_schedule_paused("s0020", 1, true).await.unwrap();
    assert!(!has("s0020").await);
    d.set_schedule_paused("s0020", 2, false).await.unwrap();
    assert!(has("s0020").await);
    d.unregister_schedule("s0020", 3).await.unwrap();
    assert!(!has("s0020").await);
    let later = f.now().await + Duration::milliseconds(200);
    d.declare_schedule(ScheduleDef::every("s0020", 1), target(), 4, later)
        .await
        .unwrap();
    assert!(!has("s0020").await);
    f.reach(later).await;
    let tail = d
        .list_due_schedules(DueSchedules {
            after: Some(DueCursor {
                next_run_at: due,
                id: "s0063".into(),
            }),
            ..DueSchedules::new(f.now().await)
        })
        .await
        .unwrap();
    assert_eq!(tail.len(), 1);
    assert_eq!((&*tail[0].def.id, tail[0].revision), ("s0020", 5));
}

pub async fn c64_heterogeneous_callbacks_and_target_policy(f: Fixture) {
    let b = &f.store;
    let unindexed = JobLoom::with_backend("unindexed", step_probe::Probe::new(b.clone()));
    let missing = unindexed
        .register_schedule(ScheduleDef::every("unsupported", 10), || async { Ok(None) })
        .await
        .unwrap_err();
    assert_eq!(missing.code(), "backend_unavailable");
    assert!(missing.to_string().contains("list_due_schedules"));
    error(b.get_schedule("unsupported").await, "not_found");
    let a = JobLoom::with_backend("a", b.clone());
    let c = JobLoom::with_backend("b", b.clone());
    let due = f.now().await + Duration::milliseconds(500);
    for (app, id) in [(&a, "left"), (&c, "right")] {
        let def = ScheduleDef::every(id, 10);
        b.upsert_schedule(def.clone(), Some(due)).await.unwrap();
        app.register_schedule(def, || async { Ok(None) })
            .await
            .unwrap();
    }
    let d = b.dispatch_store().unwrap();
    let declare = |id| d.declare_schedule(ScheduleDef::every(id, 10), target(), 0, due);
    declare("s").await.unwrap();
    let flag = Arc::new(AtomicBool::new(false));
    let allowed = flag.clone();
    let gate=JobLoom::with_backend("gate",b.clone()).with_dispatch_policy("test",move |auth| {
        matches!(auth,DispatchAuthorization::Schedule {target,..} if target.payload_json!=r#"{"page":1}"# || allowed.load(Ordering::SeqCst))
    }).unwrap();
    f.reach(due).await;
    let pass = |app: JobLoom| async move { tick(&app, &mut ScheduleSweep::default()).await };
    assert_eq!(pass(gate.clone()).await.claim_requests, 0);
    let (left, right) = race(pass(a.clone()), pass(c.clone())).await;
    assert_eq!((left.dispatched, right.dispatched), (1, 1));
    for (app, id) in [(&a, "left"), (&c, "right")] {
        let runs = b.list_schedule_runs(id, Default::default()).await.unwrap();
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].instance_id, app.health().instance_id);
    }
    error(
        gate.dispatch_schedule_now("s", 1, REQUEST).await,
        "forbidden",
    );
    error(a.dispatch_schedule_now("s", 1, REQUEST).await, "forbidden");
    flag.store(true, Ordering::SeqCst);
    assert_eq!(pass(gate.clone()).await.dispatched, 1);
    assert_eq!(pass(gate).await.dispatched, 0);
    let jobs = b.list_jobs(Default::default()).await.unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].attempts, 0);
    assert_eq!(
        b.get_schedule("s").await.unwrap().next_run_at,
        Some(due + Duration::seconds(10))
    );
    let later = f.now().await + Duration::milliseconds(300);
    for id in ["stop1", "stop2"] {
        d.declare_schedule(ScheduleDef::every(id, 10), target(), 0, later)
            .await
            .unwrap();
    }
    f.reach(later).await;
    let stop = CancellationToken::new();
    let cancel = stop.clone();
    let stopped = JobLoom::with_backend("stop", b.clone())
        .with_dispatch_policy("test", move |_| {
            cancel.cancel();
            true
        })
        .unwrap();
    let step = stopped
        .scheduler_tick(&mut ScheduleSweep::default(), 64, None, &stop)
        .await
        .unwrap();
    assert_eq!(
        (step.due_rows, step.inspected, step.claim_requests),
        (2, 1, 0)
    );
    let editor = dispatcher(&f);
    let actor = JobLoom::with_backend("actor", b.clone())
        .with_dispatch_policy("test", move |auth| {
            if let DispatchAuthorization::Schedule { schedule, .. } = auth {
                if schedule.id == "stop1" {
                    // Interleave a real edit after discovery, outside store locks.
                    tokio::task::block_in_place(|| {
                        tokio::runtime::Handle::current()
                            .block_on(editor.set_schedule_paused("stop1", 1, true))
                    })
                    .unwrap();
                    return true;
                }
                flag.store(false, Ordering::SeqCst);
            }
            flag.load(Ordering::SeqCst)
        })
        .unwrap();
    let step = pass(actor).await;
    assert_eq!((step.claim_requests, step.dispatched), (1, 0));
    assert!(b.get_schedule("stop1").await.unwrap().paused);
    assert_eq!(b.list_jobs(Default::default()).await.unwrap().len(), 1);
    assert_eq!(
        b.leader_lock()
            .unwrap()
            .try_acquire("scheduler", "free", 3000)
            .await
            .unwrap()
            .unwrap()
            .generation,
        1
    );
}
