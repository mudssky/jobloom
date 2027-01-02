//! Exercise both gates on the real Tower adapter; no private values in
//! success or error DTOs. High-generation fixtures also run in finish_tests.
use super::*;
use jobloom::{
    BackendMode, CancellationToken, DispatchAction, DispatchAuthorization, EnqueueTarget,
    RetentionPolicy, RunFinishPolicy, RunStatus, ScheduleSweep,
};
use serde_json::Value;

const REQUEST: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const DECLARE: &str = "schedules/declare";
const PAUSE: &str = "schedules/set-paused";
const FIRE: &str = "schedules/dispatch";
const RETIRE: &str = "schedules/unregister";
const DEFINITIONS: &str = "schedules/definitions";
const HISTORY: &str = "schedules/s/deliveries";

fn granted(app: &JobLoom, p: Permission) -> OpsService {
    OpsService::new(app.clone())
        .with_writes()
        .with_authorizer(move |_, requested| {
            if p == requested {
                Ok(())
            } else {
                Err(JobLoomError::Forbidden)
            }
        })
}

fn declaration() -> Value {
    json!({"id":"s","expected_revision":0,"queue":"bulk","job_type":"fetch","interval_seconds":5,"input":{"page":1}})
}

async fn write(service: &OpsService, path: &str, body: Value, status: u16) -> Value {
    let out = send(service, message("POST", path, body.to_string()), status).await;
    for field in ["input", "concurrency_key", "target_json", "request_id"] {
        assert!(!out.to_string().contains(field));
    }
    out
}

async fn dispatch_inputs(app: &JobLoom) {
    let data = std::fs::read("../spec/v1/conformance/dispatch-inputs.json").unwrap();
    let cases: Value = serde_json::from_slice(&data).unwrap();
    let mut valid = cases["valid"].as_array().unwrap().clone();
    let mut invalid = cases["invalid"].as_array().unwrap().clone();
    assert!(!valid.is_empty() && !invalid.is_empty());
    let depth = cases["limits"]["max_depth"].as_u64().unwrap() as usize;
    let width = cases["limits"]["max_object_members"].as_u64().unwrap() as usize;
    assert_eq!((depth, width), (8, 128));
    let object = |n| Value::Object((0..n).map(|i| (format!("k{i}"), json!(i))).collect());
    valid.push(object(width));
    valid.push(json!({"nested":[object(width),object(width)]}));
    invalid.push(object(width + 1));
    invalid.push(json!({"nested":[object(width+1)]}));
    for leaf in [
        Value::Null,
        json!(false),
        json!(1),
        json!("ok"),
        json!({}),
        json!([]),
    ] {
        // Start at depth 1 (input), alternating arrays and objects.
        let wrap = |max| {
            (1..max).rev().fold(leaf.clone(), |child, i| {
                if i % 2 == 1 {
                    json!({"v":child})
                } else {
                    json!([child])
                }
            })
        };
        valid.push(wrap(depth));
        invalid.push(wrap(depth + 1));
    }
    // A permissive policy makes a missing parser guard visible as a write,
    // not another kind of authorization denial.
    use std::sync::atomic::{AtomicUsize, Ordering};
    let approvals = Arc::new(AtomicUsize::new(0));
    let count = approvals.clone();
    let host = app
        .clone()
        .with_dispatch_policy("vectors", move |_| {
            count.fetch_add(1, Ordering::SeqCst);
            true
        })
        .unwrap();
    let edit = granted(&host, Permission::Dispatch);
    let mut body = declaration();
    body["id"] = json!("rejected-case");
    for input in invalid {
        body["input"] = input;
        assert_eq!(
            write(&edit, DECLARE, body.clone(), 400).await["code"],
            "invalid_argument"
        );
    }
    assert_eq!(approvals.load(Ordering::SeqCst), 0);
    assert!(
        host.list_schedule_definitions(Some("rejected-case"))
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        host.backend()
            .list_jobs(Default::default())
            .await
            .unwrap()
            .is_empty()
    );
    for (n, input) in valid.iter().enumerate() {
        let id = format!("approved-case-{n}");
        body["id"] = json!(id);
        body["input"] = input.clone();
        assert_eq!(
            write(&edit, DECLARE, body.clone(), 200).await["revision"],
            1
        );
        host.unregister_schedule(&id, 1).await.unwrap();
    }
}

pub async fn permissions(app: JobLoom) {
    dispatch_inputs(&app).await;
    assert_eq!(Permission::Dispatch.as_str(), "ops:dispatch");
    write(&writable(&app), DECLARE, declaration(), 403).await;
    let app = app
        .with_dispatch_policy("ns", |request| {
            matches!(
                request,
                DispatchAuthorization::Schedule {namespace: "ns", target, ..}
                    if target.queue == "bulk" && target.job_type == "fetch"
                        && target.payload_json == r#"{"page":1}"#
            )
        })
        .unwrap();
    let read = granted(&app, Permission::Read);
    let edit = granted(&app, Permission::Dispatch);
    let control = granted(&app, Permission::Control);
    let mounted = OpsService::read_only(app.backend().clone(), || panic!("health not needed"))
        .with_authorizer(|_, _| Ok(()))
        .with_writes();
    let pause = json!({"id":"s","expected_revision":1,"paused":true});
    let fire = json!({"id":"s","expected_revision":2,"request_id":REQUEST});
    let retire = json!({"id":"s","expected_revision":2});
    for (path, p, body) in [
        (DECLARE, Permission::Read, declaration()),
        (FIRE, Permission::Control, fire.clone()),
        (PAUSE, Permission::Replay, pause.clone()),
        (RETIRE, Permission::Maintenance, retire.clone()),
    ] {
        let forbidden = granted(&app, p);
        for host in [&forbidden, &mounted] {
            assert_eq!(
                send(host, message("POST", path, "not json"), 403).await["code"],
                "forbidden"
            );
            write(host, path, body.clone(), 403).await;
        }
    }
    get(&edit, DEFINITIONS, 403).await;
    get(&edit, "schedules/definitions?invalid", 403).await;
    for path in [
        "schedules/definitions?id=",
        "schedules/definitions?id=a&id=b",
        "schedules/definitions?limit=1",
    ] {
        get(&read, path, 400).await;
    }
    for name in [
        "id",
        "expected_revision",
        "job_type",
        "queue",
        "interval_seconds",
        "input",
    ] {
        let mut body = declaration();
        body.as_object_mut().unwrap().remove(name);
        write(&edit, DECLARE, body, 400).await;
    }
    for (name, val, code) in [
        ("queue", json!("other"), 403),
        ("job_type", json!("other"), 403),
        ("input", json!({"page":2}), 403),
        ("mode", Value::Null, 400),
        ("timezone", Value::Null, 400),
        ("cron_expr", json!("* * * * *"), 400),
        ("expected_revision", json!("0"), 400),
        ("expected_revision", json!(true), 400),
        ("expected_revision", json!(0.5), 400),
        ("expected_revision", json!(-1), 400),
        ("expected_revision", json!(2147483648u64), 400),
        ("name", json!("  "), 400),
        ("input", json!([]), 400),
        ("input", Value::Null, 400),
        ("id", json!("../bad"), 400),
        ("dedup_key", json!("PRIVATE"), 400),
        ("input", json!({"nested":[{"secret":true}]}), 400),
        ("input", json!({"path":"https://private.invalid"}), 400),
        ("input", json!({"concurrency_key":"PRIVATE"}), 400),
    ] {
        let mut body = declaration();
        body[name] = val;
        write(&edit, DECLARE, body, code).await;
    }
    let raw = declaration().to_string();
    for body in [
        raw.replace(r#""id":"s""#, r#""id":"s","id":"s""#),
        raw.replace(r#"{"page":1}"#, r#"{"page":1,"p\u0061ge":1}"#),
        raw.replace(r#"{"page":1}"#, r#"{"array":[{"x":0,"x":1}]}"#),
        raw.replace(
            r#"{"page":1}"#,
            &format!("{{{}\"page\":1}}", " ".repeat(16_375)),
        ),
        format!("{raw}{}", " ".repeat(65536)),
    ] {
        send(&edit, message("POST", DECLARE, body), 400).await;
    }
    write(&edit, "schedules/declare?extra=1", declaration(), 400).await;
    assert!(app.backend().list_schedules().await.unwrap().is_empty());
    for zone in ["", "CST", " Asia/Shanghai", "Asia/Unknown"] {
        let mut bad = declaration();
        bad["timezone"] = json!(zone);
        write(&edit, DECLARE, bad, 400).await;
    }
    let mut legacy = declaration();
    legacy.as_object_mut().unwrap().remove("interval_seconds");
    legacy["cron_expr"] = json!("15/20 9 * * 1-5");
    write(&edit, DECLARE, legacy.clone(), 400).await;
    let mut alias = declaration();
    alias["timezone"] = json!("US/pacific");
    let created = write(&edit, DECLARE, alias, 200).await;
    legacy["expected_revision"] = json!(1);
    write(&edit, DECLARE, legacy, 400).await;
    assert_eq!(created["schedule"]["timezone"], "America/Los_Angeles");
    assert_eq!(
        get(&read, "schedules", 200).await["schedules"][0]["timezone"],
        "America/Los_Angeles"
    );
    assert_eq!(
        get(&read, DEFINITIONS, 200).await["definitions"][0]["schedule"]["timezone"],
        "America/Los_Angeles"
    );
    assert_eq!(created["revision"], 1);
    assert_eq!(created["kind"], "enqueue");
    assert_eq!(created["schedule"]["id"], "s");
    for path in ["schedules/s/run", "schedules/s/pause", "schedules/s/resume"] {
        assert_eq!(
            post(&control, path, 409).await["code"],
            "invalid_state_transition"
        );
    }
    for id in [
        "",
        "bad",
        "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaag",
    ] {
        write(
            &edit,
            FIRE,
            json!({"id":"s","expected_revision":1,"request_id":id}),
            400,
        )
        .await;
    }
    for (path, body) in [
        (FIRE, json!({"id":"s","expected_revision":1})),
        (RETIRE, pause.clone()),
        (PAUSE, json!({"id":"s","expected_revision":1,"paused":null})),
        (PAUSE, fire.clone()),
    ] {
        write(&edit, path, body, 400).await;
    }
    write(
        &edit,
        RETIRE,
        json!({"id":"missing","expected_revision":1}),
        404,
    )
    .await;
    assert_eq!(write(&edit, PAUSE, pause, 200).await["revision"], 2);
    write(
        &edit,
        FIRE,
        json!({"id":"s","expected_revision":1,"request_id":REQUEST}),
        409,
    )
    .await;
    let delivered = write(&edit, FIRE, fire.clone(), 200).await;
    assert_eq!(delivered["outcome"], "enqueued");
    assert_eq!(delivered["id"], format!("srun_{REQUEST}"));
    assert_eq!(write(&edit, FIRE, fire, 200).await, delivered);
    let tomb = write(&edit, RETIRE, retire, 200).await;
    assert_eq!(
        tomb,
        json!({"id":"s","revision":3,"kind":"enqueue","deleted":true})
    );
    write(&edit, DECLARE, declaration(), 409).await;
    assert_eq!(
        get(&read, "schedules/definitions?id=s", 200).await["definitions"],
        json!([tomb])
    );
    assert_eq!(
        get(&read, DEFINITIONS, 200).await,
        json!({"definitions":[]})
    );
    assert_eq!(get(&read, HISTORY, 200).await["deliveries"][0], delivered);
    assert_eq!(
        app.backend()
            .list_jobs(Default::default())
            .await
            .unwrap()
            .len(),
        1
    );
    app.register_schedule(ScheduleDef::every("cb", 60), || async { Ok(None) })
        .await
        .unwrap();
    for (path, mut body) in [
        (RETIRE, json!({})),
        (FIRE, json!({"request_id":REQUEST})),
        (PAUSE, json!({"paused":true})),
        (DECLARE, declaration()),
    ] {
        body["id"] = json!("cb");
        body["expected_revision"] = json!(1);
        write(&edit, path, body, 409).await;
    }
    assert_eq!(
        post(&control, "schedules/cb/run", 202).await["status"],
        "running"
    );
    sdk_options(&app, &edit).await;
}

async fn sdk_options(app: &JobLoom, edit: &OpsService) {
    let admin = app
        .clone()
        .with_dispatch_policy("trusted", |_| true)
        .unwrap();
    for (id, key) in [("dedup", false), ("resource", true)] {
        let mut target = EnqueueTarget {
            payload_json: r#"{"page":1}"#.into(),
            ..EnqueueTarget::new("bulk", "fetch")
        };
        if key {
            target.concurrency_key = Some("PRIVATE".into());
        } else {
            target.dedup_key = Some("PRIVATE".into());
        }
        admin
            .declare_schedule(ScheduleDef::every(id, 30), target, 0)
            .await
            .unwrap();
        let mut body = declaration();
        body["id"] = json!(id);
        body["expected_revision"] = json!(1);
        write(edit, DECLARE, body, 409).await;
    }
    let mut body = declaration();
    body["id"] = json!("restricted");
    body["expected_revision"] = json!(1);
    admin
        .declare_schedule(
            ScheduleDef::every("restricted", 30),
            EnqueueTarget::new("private", "fetch"),
            0,
        )
        .await
        .unwrap();
    write(edit, DECLARE, body, 403).await;
    let mut body = declaration();
    body["id"] = json!("allowed");
    write(edit, DECLARE, body.clone(), 200).await;
    body["expected_revision"] = json!(1);
    body["input"] = json!({"page":2});
    write(edit, DECLARE, body, 403).await;

    // The exact raw representation is preserved, including whitespace.
    let input = format!("{{{}\"page\":1}}", " ".repeat(16_374));
    assert_eq!(input.len(), 16_384);
    let copy = input.clone();
    let exact=app.clone().with_dispatch_policy("raw",move |auth|matches!(auth,
        DispatchAuthorization::Schedule{action:DispatchAction::Declare,target,..} if target.payload_json==copy)).unwrap();
    let body = declaration()
        .to_string()
        .replace(r#""id":"s""#, r#""id":"raw""#)
        .replace(r#"{"page":1}"#, &input);
    send(&writable(&exact), message("POST", DECLARE, body), 200).await;
    let persisted = app
        .backend()
        .dispatch_store()
        .unwrap()
        .schedule_record("raw")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(persisted.target.unwrap().payload_json, input);
    get(&OpsService::new(app.clone()), DEFINITIONS, 200).await;
}

pub async fn views(app: JobLoom) {
    let app = app.with_dispatch_policy("ns", |_| true).unwrap();
    let read = granted(&app, Permission::Read);
    let control = granted(&app, Permission::Control);
    let b = app.backend();
    let due = b.now().await.unwrap() + chrono::Duration::milliseconds(200);
    let target = EnqueueTarget {
        payload_json: r#"{"page":"PRIVATE"}"#.into(),
        ..EnqueueTarget::new("bulk", "fetch")
    };
    b.dispatch_store()
        .unwrap()
        .declare_schedule(ScheduleDef::every("s", 5), target, 0, due)
        .await
        .unwrap();
    while b.now().await.unwrap() < due {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let tick = app
        .scheduler_tick(
            &mut ScheduleSweep::default(),
            64,
            None,
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(tick.dispatched, 1);
    let j = b
        .claim(ClaimRequest {
            queue: "bulk".into(),
            ..ClaimRequest::new("worker")
        })
        .await
        .unwrap()
        .pop()
        .unwrap();
    b.fail_or_retry(&j.lease(), None, "PRIVATE_DETAIL".into(), None)
        .await
        .unwrap();
    let mut req = SubmitRunRequest::new("fetch", vec![SubmitRunItem::new(json!("PRIVATE"))]);
    req.metadata_json = Some(json!({"note":"PRIVATE"}));
    req.on_finish = Some(RunFinishPolicy {
        payload_json: r#"{"note":"PRIVATE"}"#.into(),
        ..RunFinishPolicy::new("reports", "summarize")
    });
    let id = app.submit_run(req.clone()).await.unwrap().id;
    let path = format!("runs/{id}/finishes");
    get(&control, &path, 403).await;
    get(&control, HISTORY, 403).await;
    for path in ["schedules/missing/deliveries", "runs/missing/finishes"] {
        get(&read, path, 404).await;
    }
    let work = b
        .claim(ClaimRequest::new("worker"))
        .await
        .unwrap()
        .pop()
        .unwrap();
    b.complete(&work.lease(), Some(json!("PRIVATE_RESULT")))
        .await
        .unwrap();
    let deliveries = get(&read, &format!("{HISTORY}?limit=1"), 200).await;
    let delivery = &deliveries["deliveries"][0];
    assert_eq!(delivery["outcome"], "enqueued");
    assert_eq!(delivery["job_id"], j.job.id);
    assert_eq!(delivery["job_status"], "dead");
    let history = get(&read, &path, 200).await;
    assert_eq!(history["truncated"], false);
    assert_eq!(history["finishes"][0]["terminal_generation"], "1");
    assert_eq!(history["finishes"][0]["job_status"], "pending");
    assert_eq!(history["finishes"][0]["job_id"], format!("fin_{id}_1"));
    assert!(
        get(&read, "runs", 200).await["runs"][0]
            .get("terminal_generation")
            .is_none()
    );
    assert_eq!(
        get(&read, "schedules", 200).await["schedules"][0]["consecutive_failures"],
        0
    );
    tokio::time::sleep(Duration::from_millis(10)).await;
    let cleanup = b
        .retention_store()
        .unwrap()
        .cleanup(RetentionPolicy {
            dead_ms: 1,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(cleanup.jobs, 1);
    let missing = get(&read, HISTORY, 200).await;
    let retained = &missing["deliveries"][0];
    assert_eq!(retained["job_id"], j.job.id);
    assert_eq!(retained.get("job_status"), Some(&Value::Null));
    get(&read, &format!("{path}?limit=1"), 400).await;
    get(&read, &format!("{HISTORY}?limit=0"), 400).await;
    req.on_finish.as_mut().unwrap().when = Some(vec![RunStatus::Completed]);
    let skipped = app.submit_run(req).await.unwrap();
    b.cancel_run(&skipped.id).await.unwrap();
    let page = get(&read, &format!("runs/{}/finishes", skipped.id), 200).await;
    let row = &page["finishes"][0];
    assert_eq!(row["outcome"], "skipped");
    assert!(row.get("job_id").is_none() && row.get("job_status").is_none());
    pages(app).await;
}

async fn pages(app: JobLoom) {
    let fixed = app.backend().mode() == BackendMode::Memory;
    let app = if fixed {
        let now = DateTime::<Utc>::from_timestamp_millis(1_767_225_600_000).unwrap();
        JobLoom::with_backend("fixed", Arc::new(MemoryBackend::with_clock(move || now)))
            .with_dispatch_policy("ns", |_| true)
            .unwrap()
    } else {
        app
    };
    let read = granted(&app, Permission::Read);
    app.declare_schedule(
        ScheduleDef::every("tied", 30),
        EnqueueTarget::new("bulk", "fetch"),
        0,
    )
    .await
    .unwrap();
    let mut expected = Vec::new();
    for n in [3, 1, 4, 2] {
        let row = app
            .dispatch_schedule_now("tied", 1, &format!("{n:032x}"))
            .await
            .unwrap();
        expected.push((row.started_at, row.id));
    }
    app.unregister_schedule("tied", 1).await.unwrap();
    expected.sort_unstable_by(|a, b| b.cmp(a));
    if fixed {
        assert_eq!(expected[0].0, expected[3].0);
    }
    let url = "schedules/tied/deliveries?limit=2";
    let a = get(&read, url, 200).await;
    let b = get(
        &read,
        &format!("{url}&cursor={}", a["next_cursor"].as_str().unwrap()),
        200,
    )
    .await;
    assert!(b.get("next_cursor").is_none());
    let rows = [&a, &b]
        .into_iter()
        .flat_map(|page| page["deliveries"].as_array().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(rows.len(), 4);
    for (row, (_, id)) in rows.iter().zip(expected) {
        assert_eq!(row["id"], id);
        assert_eq!(row["schedule_id"], "tied");
        assert_eq!(row["revision"], 1);
    }
}
