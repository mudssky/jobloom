//! Render the historical schema, never downgrade a live database or
//! synthesize old checksums from a modified version of the current schema.
use sha2::{Digest, Sha256};

pub fn previous(pg: bool, revision: usize) -> String {
    let (sources, at, cursor) = if pg {
        (
            [
                include_str!("../../contracts/postgres.sql"),
                include_str!("../../contracts/postgres_0002.sql"),
                include_str!("../../contracts/postgres_0003.sql"),
                include_str!("../../contracts/postgres_0004.sql"),
                include_str!("../../contracts/postgres_0005.sql"),
            ],
            "to_timestamp(1)",
            "to_timestamp(60)",
        )
    } else {
        (
            [
                include_str!("../../contracts/sqlite.sql"),
                include_str!("../../contracts/sqlite_0002.sql"),
                include_str!("../../contracts/sqlite_0003.sql"),
                include_str!("../../contracts/sqlite_0004.sql"),
                include_str!("../../contracts/sqlite_0005.sql"),
            ],
            "1000",
            "60000",
        )
    };
    let mut sql = String::new();
    for (i, source) in sources.into_iter().take(revision).enumerate() {
        sql.push_str(source);
        let checksum = Sha256::digest(source.as_bytes())
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();
        sql.push_str(&format!(
            "\nINSERT INTO jobloom_schema_migrations VALUES('000{}','{checksum}',{at});\n",
            i + 1
        ));
    }
    sql.push_str(&format!("
        INSERT INTO jobloom_schedules(id,name,interval_seconds,paused,revision,next_run_at,updated_at)
            VALUES('cb','cb',60,true,7,{cursor},{at});
        INSERT INTO jobloom_schedule_runs(id,schedule_id,trigger_source,instance_id,status,started_at,finished_at,duration_ms)
            VALUES('old1','cb','manual','old','completed',{at},{at},0),('old2','cb','manual','old','completed',{at},{at},0);
        INSERT INTO jobloom_runs(id,task_type,status,total_items,completed_items,created_at,started_at,finished_at,updated_at)
            VALUES('r','fetch','completed',1,1,{at},{at},{at},{at});
        INSERT INTO jobloom_jobs(id,run_id,item_key,job_type,status,attempts,fencing_token,run_at,created_at,started_at,finished_at,updated_at)
            VALUES('x','r','x','fetch','completed',1,1,{at},{at},{at},{at},{at});
    "));
    sql.replace("jobloom_", "q_")
}
