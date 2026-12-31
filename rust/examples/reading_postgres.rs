use jobloom::{ExecutionResult, JobLoom, JobStatus};
use serde_json::json;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let loom = JobLoom::postgres(jobloom::PostgresConfig {
        dsn: std::env::var("JOBLOOM_DEMO_PG_DSN")?,
        naming: jobloom::DatabaseNamingConfig {
            table_prefix: "reading_".into(),
            ..Default::default()
        },
        auto_migrate: true,
        ..Default::default()
    })
    .await?;
    loom.register_job("article.reading_time", |_ctx, job| async move {
        let article = job.payload_json;
        let Some(body) = article["body"].as_str() else {
            return ExecutionResult::failed("Expected article text");
        };
        ExecutionResult::completed(Some(json!({
            "title": article["title"],
            "seconds": body.chars().count().div_ceil(5),
        })))
    })?;

    let article = json!({
        "title": "海边散步",
        "body": "清晨的海风吹过松林，小路的尽头是一片蓝色的大海。",
    });
    let admission = loom
        .enqueue("article.reading_time", article)?
        .send()
        .await?;
    loom.run_once("default", 1).await?;

    let saved = loom.backend().get_job(&admission.job.id).await?;
    if saved.status != JobStatus::Completed {
        return Err("Job did not complete".into());
    }
    let result = saved.result_json.ok_or("Missing result")?;
    let title = result["title"].as_str().ok_or("Missing title")?;
    println!("completed | {title} | {} s", result["seconds"]);
    Ok(())
}
