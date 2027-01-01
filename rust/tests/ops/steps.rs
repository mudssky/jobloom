//! C84. A reader needs neither a controller nor handler registration.
//! Wide lifetime ordinals are separately seeded in backend/fencing_tests.
use super::*;

pub async fn check(app: JobLoom) {
    let db = app.backend().clone();
    let job = app
        .enqueue("fetch", "PRIVATE")
        .unwrap()
        .send()
        .await
        .unwrap()
        .job;
    let path = format!("jobs/{}/steps", job.id);
    let service = OpsService::read_only(db.clone(), move || app.health())
        .with_public_labels(["download"])
        .with_authorizer(|_, permission| {
            assert_eq!(permission, Permission::Read);
            Ok(())
        });
    let denied = service
        .clone()
        .with_authorizer(|_, _| Err(JobLoomError::Forbidden));
    get(&denied, &path, 403).await;
    get(&denied, "jobs/%ZZ/steps?limit=1", 403).await;
    let unauthorized = service
        .clone()
        .with_authorizer(|_, _| Err(JobLoomError::Unauthorized));
    get(&unauthorized, &path, 401).await;
    get(&service, &format!("{path}?limit=1"), 400).await;
    post(&service, &path, 404).await;
    assert_eq!(
        get(&service, &path, 200).await,
        json!({"job_id":job.id,"present":true,"steps":[]})
    );
    assert_eq!(
        get(&service, "jobs/missing/steps", 200).await,
        json!({"job_id":"missing","present":false,"steps":[]})
    );

    let lease = db
        .claim(ClaimRequest::new("PRIVATE"))
        .await
        .unwrap()
        .pop()
        .unwrap()
        .lease();
    let store = db.step_store().unwrap();
    store
        .commit_step(&lease, "PRIVATE@v1", "null", Some("download"))
        .await
        .unwrap();
    store
        .commit_step(&lease, "PRIVATE@v2", r#""PRIVATE""#, Some("PRIVATE"))
        .await
        .unwrap();
    db.fail_or_retry(
        &lease,
        None,
        "PRIVATE".into(),
        Some(db.now().await.unwrap()),
    )
    .await
    .unwrap();
    let lease = db
        .claim(ClaimRequest::new("new"))
        .await
        .unwrap()
        .pop()
        .unwrap()
        .lease();
    store.load_step(&lease, "PRIVATE@v1").await.unwrap();
    let view = get(&service, &path, 200).await;
    let rows = view["steps"].as_array().unwrap();
    assert_eq!(view.as_object().unwrap().len(), 3);
    assert_eq!(rows.len(), 2);
    for row in rows {
        assert_eq!(row.as_object().unwrap().len(), 7);
        assert_eq!(row["committed_attempt"], "1");
        assert_eq!(row["committed_at"].as_str().unwrap().len(), 24);
        assert!(row["committed_at"].as_str().unwrap().ends_with('Z'));
    }
    assert_eq!(rows[0]["ordinal"], 1);
    assert_eq!(rows[0]["size_bytes"], 4);
    assert_eq!(rows[0]["label"], "download");
    assert_eq!(rows[0]["reused_attempt"], "2");
    assert!(rows[0]["reused_at"].is_string());
    assert_eq!(rows[1]["ordinal"], 2);
    assert_eq!(rows[1]["size_bytes"], 9);
    for key in ["label", "reused_attempt", "reused_at"] {
        assert_eq!(rows[1].get(key), Some(&serde_json::Value::Null));
    }
}
