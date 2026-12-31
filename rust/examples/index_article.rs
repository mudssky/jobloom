use jobloom::{ExecutionResult, JobLoom};
use serde_json::json;

#[tokio::main]
async fn main() -> jobloom::Result<()> {
    let loom = JobLoom::sqlite("articles.db").await?;
    loom.register_job("search.index", |_ctx, job| async move {
        let article = job.payload_json;
        let Some(body) = article["body"].as_str() else {
            return ExecutionResult::failed("Expected article text");
        };
        let entry = json!({
            "slug": article["slug"],
            "title": article["title"],
            "excerpt": body.chars().take(9).collect::<String>(),
        });
        let write = tokio::task::spawn_blocking(move || {
            std::fs::write("search-index.json", entry.to_string())
        });
        match write.await {
            Ok(Ok(())) => {
                println!("indexed: {}", job.id);
                ExecutionResult::completed(None)
            }
            _ => ExecutionResult::retry("Index write failed", None),
        }
    })?;
    loom.run_once("default", 1).await?;
    Ok(())
}
