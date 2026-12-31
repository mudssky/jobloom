use jobloom::JobLoom;
use serde_json::json;

#[tokio::main]
async fn main() -> jobloom::Result<()> {
    let loom = JobLoom::sqlite("articles.db").await?;
    let article = json!({
        "slug": "seaside",
        "title": "海边散步",
        "body": "清晨的海风吹过松林，小路的尽头是一片蓝色的大海。",
    });
    let admission = loom.enqueue("search.index", article)?.send().await?;
    println!("queued: {}", admission.job.id);
    Ok(())
}
