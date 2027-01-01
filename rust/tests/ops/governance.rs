//! Shared Tower probes. The body helper also rejects any projection of
//! private fields; none of these services has a handler registry.
use std::time::Duration;

use chrono::SecondsFormat;
use jobloom::*;
use serde_json::{Value, json};
use tokio::time::{Instant, sleep};

use super::{get, message, send};

fn mount(loom: &JobLoom, grant: Permission) -> OpsService {
    OpsService::new(loom.clone())
        .with_writes()
        .with_authorizer(move |_, required| {
            if grant == required {
                Ok(())
            } else {
                Err(JobLoomError::Forbidden)
            }
        })
}

async fn submit(service: &OpsService, route: &str, body: Value, status: u16) -> Value {
    send(service, message("POST", route, body.to_string()), status).await
}

async fn fail(loom: &JobLoom, queue: &str, code: &str) -> Job {
    let b = loom.backend();
    let request = ClaimRequest {
        queue: queue.into(),
        ..ClaimRequest::new("worker")
    };
    let owner = b.claim(request).await.unwrap().pop().unwrap();
    b.fail_or_retry(
        &owner.lease(),
        Some(code.into()),
        "message_PRIVATE".into(),
        None,
    )
    .await
    .unwrap()
}

async fn death(
    loom: &JobLoom,
    queue: &str,
    kind: &str,
    code: &str,
    key: Option<&str>,
    protect: bool,
) -> Job {
    let mut admission = loom
        .enqueue(kind, json!({"private":"payload_PRIVATE"}))
        .unwrap()
        .queue(queue);
    if let Some(key) = key {
        admission = admission.dedup_key(key);
    }
    if protect {
        admission = admission.submission_id(uuid::Uuid::new_v4().to_string());
    }
    let id = admission.send().await.unwrap().job.id;
    let lost = fail(loom, queue, code).await;
    assert_eq!(lost.id, id);
    lost
}

pub(super) async fn preview(loom: JobLoom) {
    let service = OpsService::new(loom.clone()).with_public_labels(["remote_busy"]);
    let mut matching = [
        death(
            &loom,
            "default",
            "fetch",
            "remote_busy",
            Some("DEDUP_PRIVATE"),
            false,
        )
        .await,
        death(&loom, "default", "fetch", "remote_busy", None, false).await,
    ];
    matching.sort_by(|a, b| (b.finished_at, &b.id).cmp(&(a.finished_at, &a.id)));
    let private = death(&loom, "default", "fetch", "private_code", None, false).await;
    death(&loom, "other", "fetch", "remote_busy", None, false).await;
    death(&loom, "default", "index", "remote_busy", None, false).await;
    let member = SubmitRunItem::new(json!("PRIVATE"));
    loom.submit_run(SubmitRunRequest::new("fetch", vec![member]))
        .await
        .unwrap();
    let child = fail(&loom, "default", "remote_busy").await;
    sleep(Duration::from_millis(3)).await;
    let upper = death(&loom, "default", "fetch", "remote_busy", None, false).await;
    let from = matching[1]
        .finished_at
        .unwrap()
        .to_rfc3339_opts(SecondsFormat::Millis, true);
    let before = upper
        .finished_at
        .unwrap()
        .to_rfc3339_opts(SecondsFormat::Millis, true);
    let path = format!(
        "jobs/dead?queue=default&job_type=fetch&error_code=remote_busy&finished_from={from}&finished_before={before}&limit=1"
    );
    let first = get(&service, &path, 200).await;
    let next = first["next_cursor"].as_str().unwrap();
    let last = get(&service, &format!("{path}&cursor={next}"), 200).await;
    assert!(last.get("next_cursor").is_none());
    for (page, expected) in [first, last].iter().zip(&matching) {
        assert_eq!(
            page["jobs"],
            json!([{
                "id":expected.id, "queue":"default","job_type":"fetch","last_error_code":"remote_busy",
                "finished_at":expected.finished_at.unwrap().to_rfc3339_opts(SecondsFormat::Millis,true),
                "fencing_token":expected.fencing_token.to_string()
            }])
        );
    }
    let all = get(&service, "jobs/dead", 200).await;
    let rows = all["jobs"].as_array().unwrap();
    assert_eq!(rows.len(), 6);
    assert!(
        rows.iter()
            .all(|row| row["id"] != child.id && row.get("run_id").is_none())
    );
    assert!(!all.to_string().contains("private_code"));
    assert!(
        rows.iter()
            .find(|row| row["id"] == private.id)
            .unwrap()
            .get("last_error_code")
            .is_none()
    );
    for path in [
        "jobs/dead?error_code=private_code",
        "jobs/dead?limit=101",
        "jobs/dead?queue=q&queue=q",
        "jobs/dead?finished_from=invalid",
        "jobs/dead?finished_before=2026-01-01T00:00:00Z",
        "jobs/dead?finished_from=2026-01-01T00:00:00.002Z&finished_before=2026-01-01T00:00:00.002Z",
        "jobs/dead?finished_from=2026-01-01T00:00:00.003Z&finished_before=2026-01-01T00:00:00.002Z",
        "jobs/dead?cursor=not_a_cursor",
        "jobs/dead?dedup_key=probe",
    ] {
        assert_eq!(get(&service, path, 400).await["code"], "invalid_argument");
    }
    assert_eq!(get(&service, "jobs/dead", 200).await, all);
}

pub(super) async fn replay(loom: JobLoom) {
    let b = loom.backend();
    let changed = death(&loom, "default", "fetch", "busy", None, true).await;
    let good = death(&loom, "default", "fetch", "busy", None, true).await;
    let taken = death(&loom, "default", "fetch", "busy", Some("shared"), true).await;
    let gone = death(&loom, "default", "fetch", "busy", None, false).await;
    let reader = mount(&loom, Permission::Read);
    let preview = get(&reader, "jobs/dead", 200).await;
    let rows = preview["jobs"].as_array().unwrap();
    assert_eq!(rows.len(), 4);
    let targets: Vec<_> = [&changed, &good, &taken, &gone]
        .into_iter()
        .map(|job| {
            let row = rows.iter().find(|row| row["id"] == job.id).unwrap();
            json!({"id":row["id"],"fencing_token":row["fencing_token"]})
        })
        .collect();
    b.retry_dead_job(&changed.id).await.unwrap();
    assert_eq!(fail(&loom, "default", "busy").await.fencing_token, 2);
    let replacement = loom
        .enqueue("fetch", json!({}))
        .unwrap()
        .dedup_key("shared")
        .send()
        .await
        .unwrap()
        .job;
    sleep(Duration::from_millis(3)).await;
    let removed = b
        .retention_store()
        .unwrap()
        .cleanup(RetentionPolicy {
            dead_ms: 1,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(removed.jobs, 1);
    let service = mount(&loom, Permission::Replay);
    let start = Instant::now();
    let response = submit(
        &service,
        "jobs/replay",
        json!({"targets":targets,"max_per_second":10}),
        200,
    )
    .await;
    assert!(start.elapsed() >= Duration::from_millis(300));
    let results = response["results"].as_array().unwrap();
    assert_eq!(results.len(), 4);
    for ((target, result), expected) in targets.iter().zip(results).zip([
        "invalid_state_transition",
        "",
        "already_exists",
        "not_found",
    ]) {
        assert_eq!(result["id"], target["id"]);
        assert_eq!(result["ok"], expected.is_empty());
        if !expected.is_empty() {
            assert_eq!(result["error"]["code"], expected);
        }
    }
    let again = b.get_job(&changed.id).await.unwrap();
    assert_eq!((again.status, again.fencing_token), (JobStatus::Dead, 2));
    let requeued = b.get_job(&good.id).await.unwrap();
    assert_eq!(
        (requeued.status, requeued.attempts, requeued.fencing_token),
        (JobStatus::Pending, 0, good.fencing_token)
    );
    assert_eq!(b.get_job(&taken.id).await.unwrap().status, JobStatus::Dead);
    assert_eq!(
        b.get_job(&replacement.id).await.unwrap().status,
        JobStatus::Pending
    );
}

pub(super) async fn permissions(loom: JobLoom) {
    let j = death(&loom, "default", "fetch", "busy", None, false).await;
    let read = mount(&loom, Permission::Read);
    let control = mount(&loom, Permission::Control);
    let replay = mount(&loom, Permission::Replay);
    let maintain = mount(&loom, Permission::Maintenance);
    assert_eq!(Permission::Maintenance.as_str(), "ops:maintenance");
    let direct = loom.clone();
    let reader = OpsService::read_only(loom.backend().clone(), move || direct.health())
        .with_writes()
        .with_authorizer(|_, _| Ok(()));
    let disabled = OpsService::new(loom.clone());
    for service in [&read, &reader, &disabled, &control, &replay, &maintain] {
        for (route, owner) in [
            ("queues/pause", &control),
            ("queues/resume", &control),
            ("jobs/replay", &replay),
            ("maintenance/expire", &maintain),
        ] {
            if !std::ptr::eq(service, owner) {
                assert_eq!(
                    submit(service, route, json!({}), 403).await["code"],
                    "forbidden"
                );
            }
        }
    }
    for service in [&control, &replay, &maintain] {
        get(service, "queues/pauses?bad=query", 403).await;
        get(service, "jobs/dead?bad=query", 403).await;
    }
    let scope = json!({"queue":"bulk","job_type":"fetch"});
    assert_eq!(
        submit(&control, "queues/pause", scope.clone(), 200).await,
        json!({"queue":"bulk","job_type":"fetch","paused":true})
    );
    let typed = get(&read, "queues/pauses?queue=bulk", 200).await;
    assert_eq!(typed["pauses"].as_array().unwrap().len(), 1);
    assert_eq!(typed["pauses"][0]["job_type"], "fetch");
    submit(&control, "queues/pause", json!({"queue":"bulk"}), 200).await;
    let page = get(&read, "queues/pauses?queue=bulk&limit=1", 200).await;
    let cursor = page["next_cursor"].as_str().unwrap();
    let next = get(
        &read,
        &format!("queues/pauses?queue=bulk&limit=1&cursor={cursor}"),
        200,
    )
    .await;
    assert_ne!(page["pauses"][0]["id"], next["pauses"][0]["id"]);
    assert!(next.get("next_cursor").is_none());
    assert_eq!(
        submit(&control, "queues/resume", json!({"queue":"bulk"}), 200).await,
        json!({"queue":"bulk","paused":false})
    );
    assert_eq!(get(&read, "queues/pauses?queue=bulk", 200).await, typed);
    assert_eq!(
        submit(&control, "queues/resume", scope, 200).await["paused"],
        false
    );
    for body in [
        r#"{"queue":"q","queue":"b"}"#,
        r#"{"queue":"q","job_type":null}"#,
        r#"{"queue":"q","job_type":""}"#,
        r#"{"queue":"q","extra":true}"#,
        r#"["q"]"#,
    ] {
        send(&control, message("POST", "queues/pause", body), 400).await;
    }
    send(
        &control,
        message("POST", "queues/pause", "x".repeat(65537)),
        400,
    )
    .await;
    submit(&control, "queues/pause?queue=q", json!({"queue":"q"}), 400).await;
    for body in [
        json!({"limit":0}),
        json!({"limit":65}),
        json!({"limit":null}),
        json!({"limit":2.1}),
        json!({"workers_ms":1}),
    ] {
        submit(&maintain, "maintenance/expire", body, 400).await;
    }
    submit(&maintain, "maintenance/expire?x=y", json!({}), 400).await;
    assert_eq!(
        submit(&maintain, "maintenance/expire", json!({}), 200).await,
        json!({"expired":0})
    );
    let target = json!({"id":j.id,"fencing_token":"1"});
    for body in [
        json!({"queue":"bulk"}),
        json!({"targets":[]}),
        json!({"targets":[target, {"id":j.id,"fencing_token":"2"}]}),
        json!({"targets":[target],"max_per_second":0}),
        json!({"targets":[target],"max_per_second":101}),
        json!({"targets":[target],"max_per_second":null}),
        json!({"targets":[target],"queue":"bulk"}),
        json!({"targets":[[j.id,"1"]]}),
        json!({"targets":[target,{"id":"b","fencing_token":1}]}),
        json!({"targets":[{"id":j.id,"fencing_token":"01"}]}),
        json!({"targets":[{"id":j.id,"fencing_token":"9223372036854775808"}]}),
    ] {
        assert_eq!(
            submit(&replay, "jobs/replay", body, 400).await["code"],
            "invalid_argument"
        );
    }
    send(
        &replay,
        message(
            "POST",
            "jobs/replay",
            format!(
                r#"{{"targets":[{{"id":"{}","fencing_token":"1","fencing_token":"1"}}]}}"#,
                j.id
            ),
        ),
        400,
    )
    .await;
    submit(
        &replay,
        "jobs/replay?bad=true",
        json!({"targets":[target]}),
        400,
    )
    .await;
    assert!(
        loom.list_queue_pauses(Default::default())
            .await
            .unwrap()
            .is_empty()
    );
    let row = loom.backend().get_job(&j.id).await.unwrap();
    assert_eq!((row.status, row.fencing_token), (JobStatus::Dead, 1));
}
