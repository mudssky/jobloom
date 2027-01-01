//! One non-TLS loopback test socket per writer. The peer bypasses the
//! proxy. Count transaction starts including any unrequested retry. Only
//! withhold the selected server CommandComplete(COMMIT) and close the link.
use super::{lost_reply, rollback};
use jobloom::{PostgresBackend, PostgresConfig};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions, PgSslMode};
use std::io;
use std::net::Ipv4Addr;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use tokio::io::{AsyncReadExt, AsyncWriteExt, copy};
use tokio::net::{
    TcpListener, TcpStream,
    tcp::{OwnedReadHalf, OwnedWriteHalf},
};

#[derive(Default)]
struct Monitor {
    armed: AtomicBool,
    started: AtomicUsize,
    committed: AtomicUsize,
}

async fn forward(
    mut reader: OwnedReadHalf,
    mut writer: OwnedWriteHalf,
    monitor: &Monitor,
) -> io::Result<()> {
    loop {
        let kind = reader.read_u8().await?;
        let n = reader.read_u32().await?;
        if !(4..=16 * 1024 * 1024).contains(&n) {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let mut payload = vec![0; n as usize - 4];
        reader.read_exact(&mut payload).await?;
        if kind == b'C' {
            match payload.as_slice() {
                b"BEGIN\0" => {
                    monitor.started.fetch_add(1, Ordering::SeqCst);
                }
                b"COMMIT\0" => {
                    monitor.committed.fetch_add(1, Ordering::SeqCst);
                    if monitor.armed.swap(false, Ordering::SeqCst) {
                        return Ok(());
                    }
                }
                _ => {}
            }
        }
        writer.write_u8(kind).await?;
        writer.write_u32(n).await?;
        writer.write_all(&payload).await?;
    }
}

pub async fn check(cfg: PostgresConfig, case: lost_reply::Case) {
    let peer = PostgresBackend::connect(cfg.clone()).await.unwrap();
    let options = cfg
        .dsn
        .parse::<PgConnectOptions>()
        .expect("disposable PG connection options");
    let address = (options.get_host().to_owned(), options.get_port());
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let options = options
        .host("127.0.0.1")
        .hostaddr(Ipv4Addr::LOCALHOST)
        .port(listener.local_addr().unwrap().port())
        .ssl_mode(PgSslMode::Disable);
    let monitor = Arc::new(Monitor::default());
    let link = monitor.clone();
    let proxy = tokio::spawn(async move {
        while let Ok((client, _)) = listener.accept().await {
            let (host, port) = address.clone();
            let link = link.clone();
            tokio::spawn(async move {
                let Ok(database) = TcpStream::connect((host.as_str(), port)).await else {
                    return;
                };
                let _ = client.set_nodelay(true);
                let _ = database.set_nodelay(true);
                let (mut incoming, outgoing) = client.into_split();
                let (remote, mut commands) = database.into_split();
                tokio::select! {
                    _=copy(&mut incoming,&mut commands)=>{}
                    _=forward(remote,outgoing,&link)=>{}
                }
            });
        }
    });
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await
        .map_err(|_| "PG test link unavailable")
        .unwrap();
    let writer = PostgresBackend::from_pool(pool, cfg.naming.clone(), false, false)
        .await
        .unwrap();
    let peer = std::sync::Arc::new(peer);
    lost_reply::check(
        case,
        &writer,
        peer.clone(),
        || monitor.armed.store(true, Ordering::SeqCst),
        || {
            (
                monitor.started.load(Ordering::SeqCst),
                monitor.committed.load(Ordering::SeqCst),
            )
        },
        async || {},
    )
    .await;
    writer.pool().close().await;
    proxy.abort();
    if matches!(case, lost_reply::Case::Step) {
        return;
    }
    let names = cfg.naming.postgres().unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "ALTER TABLE {} ADD CONSTRAINT block_receipt CHECK(schedule_id <> 'broken');
         ALTER TABLE {} ADD CONSTRAINT block_finish CHECK(job_type <> 'reject')",
        names.table("schedule_runs").unwrap(),
        names.table("jobs").unwrap()
    )))
    .execute(peer.pool())
    .await
    .unwrap();
    rollback::rollback(peer.as_ref()).await;
}
