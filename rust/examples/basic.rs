use jobloom::{ExecutionResult, JobLoom, Priority};

#[tokio::main]
async fn main() -> jobloom::Result<()> {
    let loom = JobLoom::memory();
    loom.register_job("catalog.refresh", |_ctx, job| async move {
        ExecutionResult::completed(Some(job.payload_json))
    })?;
    let admission = loom
        .enqueue("catalog.refresh", 42)?
        .dedup_key("catalog:42")
        .priority(Priority::HIGH)
        .send()
        .await?;
    let processed = loom.run_once("default", 1).await?;
    println!("{}: {processed} settled", admission.job.id);
    Ok(())
}
