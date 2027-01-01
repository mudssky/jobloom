//! Inspect the durable text, not a Job decoded into the SDK's Value type.
use jobloom::*;
use serde_json::json;

const INPUT: &str =
    r#"{"x": 1234567890123456789012345678901,"price": 0.1234567890123456789012345}"#;

pub async fn write(store: &dyn Backend) {
    let target = EnqueueTarget {
        payload_json: INPUT.into(),
        ..EnqueueTarget::new("bulk", "fetch")
    };
    let d = store.dispatch_store().unwrap();
    d.declare_schedule(
        ScheduleDef::every("exact", 60),
        target,
        0,
        store.now().await.unwrap() + chrono::Duration::minutes(1),
    )
    .await
    .unwrap();
    d.dispatch_schedule(DispatchRequest::manual(
        "exact",
        1,
        "writer",
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    ))
    .await
    .unwrap();
    let mut req = SubmitRunRequest::new("member", vec![SubmitRunItem::new(json!({}))]);
    req.on_finish = Some(RunFinishPolicy {
        payload_json: INPUT.into(),
        ..RunFinishPolicy::new("reports", "report")
    });
    let run = store.submit_run(req).await.unwrap();
    store.cancel_run(&run.id).await.unwrap();
}

pub fn check(rows: Vec<String>, sqlite: bool) {
    assert_eq!(rows.len(), 2);
    for raw in rows {
        assert!(raw.contains("1234567890123456789012345678901"));
        assert!(raw.contains("0.1234567890123456789012345"));
        if sqlite {
            assert!(raw.contains(INPUT));
        }
    }
}
