use super::lost_reply::configured;
use chrono::Duration;
use jobloom::*;
use tokio::time::sleep;

// Install store-specific late insert constraints for schedule "broken"
// and the "reject" finish type before running these transactions.
pub async fn rollback(peer: &dyn Backend) {
    let d = peer.dispatch_store().unwrap();
    let due = peer.now().await.unwrap() + Duration::milliseconds(300);
    let def = d
        .declare_schedule(
            ScheduleDef::every("broken", 10),
            EnqueueTarget::new("bulk", "fetch"),
            0,
            due,
        )
        .await
        .unwrap();
    let mut req = configured();
    req.on_finish.as_mut().unwrap().job_type = "reject".into();
    let parent = peer.submit_run(req).await.unwrap();
    let member = peer
        .claim(ClaimRequest::new("worker"))
        .await
        .unwrap()
        .pop()
        .unwrap();
    let jobs = peer.list_jobs(Default::default()).await.unwrap().len();
    while peer.now().await.unwrap() < due {
        sleep(std::time::Duration::from_millis(10)).await;
    }
    let dispatch =
        DispatchRequest::automatic(&def, "writer", due + Duration::seconds(10), None).unwrap();
    assert_ne!(
        d.dispatch_schedule(dispatch).await.unwrap_err().code(),
        "outcome_unknown"
    );
    assert_eq!(
        peer.get_schedule("broken").await.unwrap().next_run_at,
        Some(due)
    );
    assert!(
        peer.list_schedule_runs("broken", Default::default())
            .await
            .unwrap()
            .is_empty()
    );
    assert_ne!(
        peer.complete(&member.lease(), None)
            .await
            .unwrap_err()
            .code(),
        "outcome_unknown"
    );
    assert_eq!(
        peer.get_job(&member.job.id).await.unwrap().status,
        JobStatus::Running
    );
    let run = peer.get_run(&parent.id).await.unwrap();
    assert_eq!(
        (run.status, run.running_items, run.terminal_generation),
        (RunStatus::Running, 1, 0)
    );
    assert!(
        peer.run_finish_store()
            .unwrap()
            .list_run_finishes(&run.id)
            .await
            .unwrap()
            .finishes
            .is_empty()
    );
    assert_eq!(
        peer.list_jobs(Default::default()).await.unwrap().len(),
        jobs
    );
}
