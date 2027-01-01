//! C29 shared driver for a fresh service with an isolated store, no handlers
//! and public metadata only. Use the same HTTP/Tower surface for every backend.
use bytes::Bytes;
use http::{Request, header};
use http_body_util::{BodyExt, Full};
use jobloom::{ClaimRequest, JobLoom, JobStatus, ops::OpsService};
use serde_json::{Value, json};
use tower::ServiceExt;

pub(super) fn message(method: &str, path: &str, body: impl Into<Bytes>) -> Request<Full<Bytes>> {
    Request::builder()
        .method(method)
        .uri(format!("/api/v1/{path}"))
        .body(Full::new(body.into()))
        .unwrap()
}

pub(super) async fn send(
    service: &OpsService,
    request: Request<Full<Bytes>>,
    expected: u16,
) -> Value {
    let response = service.clone().oneshot(request).await.unwrap();
    let (parts, body) = response.into_parts();
    let raw = body.collect().await.unwrap().to_bytes();
    let wire = std::str::from_utf8(&raw).unwrap();
    assert_eq!(parts.status, expected, "{wire}");
    assert_eq!(
        parts.headers[header::CONTENT_TYPE],
        "application/json; charset=utf-8"
    );
    assert_eq!(parts.headers[header::CACHE_CONTROL], "no-store");
    if expected == 401 {
        assert_eq!(parts.headers[header::WWW_AUTHENTICATE], "Bearer")
    }
    for private in [
        "PRIVATE",
        "payload_json",
        "result_json",
        "metadata_json",
        "trace_parent",
        "dedup_key",
        "submission_id",
        "cache_key",
        "item_key",
        "locked_by",
        "locked_until",
        "active_attempt_id",
        "error_message",
        "last_summary",
    ] {
        assert!(
            !wire.contains(private),
            "private data exposed in Ops response: {private}"
        );
    }
    serde_json::from_slice(&raw).unwrap()
}

pub(super) async fn get(s: &OpsService, path: &str, status: u16) -> Value {
    send(s, message("GET", path, ""), status).await
}

pub(super) async fn post(s: &OpsService, path: &str, status: u16) -> Value {
    send(s, message("POST", path, ""), status).await
}

pub async fn check(loom: JobLoom) {
    let job = loom
        .enqueue("fetch", json!({"text":"INPUT_PRIVATE"}))
        .unwrap()
        .dedup_key("DEDUP_PRIVATE")
        .item_key("ITEM_PRIVATE")
        .trace_parent("TRACE_PRIVATE")
        .cache_key("CACHE_PRIVATE")
        .submission_id("SUBMISSION_PRIVATE")
        .send()
        .await
        .unwrap()
        .job;
    let claim = loom
        .backend()
        .claim(ClaimRequest::new("WORKER_PRIVATE"))
        .await
        .unwrap()
        .pop()
        .unwrap();
    let phase = "📚".repeat(64);
    loom.backend()
        .heartbeat(&claim.lease(), 30_000, Some(phase.clone()))
        .await
        .unwrap();
    loom.backend()
        .complete(&claim.lease(), Some(json!({"text":"RESULT_PRIVATE"})))
        .await
        .unwrap();
    let service = OpsService::new(loom.clone());
    assert_eq!(
        get(&service, "health", 200).await["backend_mode"],
        json!(loom.backend().mode())
    );
    let jobs = get(&service, "jobs?limit=1", 200).await;
    assert_eq!(jobs["jobs"].as_array().unwrap().len(), 1);
    let row = &jobs["jobs"][0];
    assert_eq!(row["status"], "completed");
    assert_eq!(row["fencing_token"], "1");
    assert!(row["phase"].is_null());
    let history = format!("jobs/{}/attempts", job.id);
    let attempts = get(&service, &history, 200).await;
    assert_eq!(attempts["attempts"].as_array().unwrap().len(), 1);
    assert_eq!(attempts["attempts"][0]["job_id"], job.id);
    assert_eq!(attempts["attempts"][0]["attempt_no"], "1");
    assert!(attempts["attempts"][0]["phase"].is_null());
    assert_eq!(
        post(&service, &format!("jobs/{}/cancel", job.id), 403).await["code"],
        "forbidden"
    );
    for path in [
        "schedules?limit=5",
        "queues/stats?cursor=x",
        "health?extra=",
    ] {
        assert_eq!(get(&service, path, 400).await["code"], "invalid_argument");
    }
    assert_eq!(
        loom.backend().get_job(&job.id).await.unwrap().status,
        JobStatus::Completed
    );
    let labels = service.with_public_labels([&phase]);
    assert_eq!(
        get(&labels, &history, 200).await["attempts"][0]["phase"],
        phase
    );
    assert_eq!(
        get(&labels, "queues/stats", 200).await["queues"][0]["completed"],
        1
    );
    assert_eq!(get(&labels, "runs", 200).await, json!({"runs":[]}));
    assert_eq!(
        get(&labels, "schedules", 200).await,
        json!({"schedules":[]})
    );
    assert_eq!(
        get(&labels, "jobs/PRIVATE/attempts", 404).await["code"],
        "not_found"
    );
}
