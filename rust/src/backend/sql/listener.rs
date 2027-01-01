//! LISTEN is connection-local state. Never borrow an application connection
//! or tie a shared subscription to the lifetime of the first caller's pool.
use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex, Weak};
use std::time::Duration;

use sqlx::postgres::{PgConnectOptions, PgListener, PgPoolOptions};
use sqlx::{ConnectOptions, PgPool};
use tokio::sync::{Notify, OnceCell};

use super::{failure, invalid, migrations::checksum};
use crate::Result;

// Private, process-local key. Only the namespace channel is sent to PG.
// The option fingerprint includes credentials and TLS settings, not merely
// the socket address. Never retain or print a raw connection URL here.
#[derive(Hash, Eq, PartialEq)]
struct Key {
    runtime: tokio::runtime::Id,
    channel: String,
    connection: String,
    options: String,
    principal: Principal,
}

type Principal = (String, String, String);
static LISTENERS: LazyLock<Mutex<HashMap<Key, Weak<Listener>>>> = LazyLock::new(Mutex::default);

pub(super) struct Listener {
    pub wake: Arc<Notify>,
    task: OnceCell<tokio::task::JoinHandle<()>>,
}

impl Drop for Listener {
    fn drop(&mut self) {
        if let Some(task) = self.task.get() {
            task.abort();
        }
        LISTENERS
            .lock()
            .expect("listener registry poisoned")
            .retain(|_, slot| slot.strong_count() > 0);
    }
}

async fn principal(pool: &PgPool) -> Result<Principal> {
    sqlx::query_as("SELECT current_database()::text,session_user::text,current_user::text")
        .fetch_one(pool)
        .await
        .map_err(failure)
}

async fn subscribe(
    options: &PgConnectOptions,
    expected: &Principal,
    channel: &str,
) -> Result<PgListener> {
    let dedicated = PgPoolOptions::new()
        .max_connections(1)
        .max_lifetime(None)
        .idle_timeout(None)
        .connect_with(options.clone().application_name("jobloom-listener"))
        .await
        .map_err(failure)?;
    // A host pool can install SET ROLE via an after_connect hook. Do not
    // silently subscribe under a different principal in that case.
    if &principal(&dedicated).await? != expected {
        return Err(invalid(
            "LISTEN requires matching dedicated session credentials",
        ));
    }
    let mut listener = PgListener::connect_with(&dedicated)
        .await
        .map_err(failure)?;
    listener.listen(channel).await.map_err(failure)?;
    listener.eager_reconnect(false);
    Ok(listener)
}

impl Listener {
    pub(super) async fn shared(pool: &PgPool, channel: String) -> Result<Arc<Self>> {
        let options = pool.connect_options();
        let principal = principal(pool).await?;
        let key = Key {
            runtime: tokio::runtime::Handle::current().id(),
            channel: channel.clone(),
            connection: checksum(options.to_url_lossy().as_str().as_bytes()),
            options: checksum(options.get_options().unwrap_or_default().as_bytes()),
            principal: principal.clone(),
        };
        let listener = {
            let mut registry = LISTENERS.lock().expect("listener registry poisoned");
            let slot = registry.entry(key).or_default();
            slot.upgrade().unwrap_or_else(|| {
                let listener = Arc::new(Self {
                    wake: Arc::default(),
                    task: OnceCell::new(),
                });
                *slot = Arc::downgrade(&listener);
                listener
            })
        };
        // Serialize just this key's asynchronous startup. Cancellation or a
        // failed initial connection must not poison a later subscriber.
        listener
            .task
            .get_or_try_init(|| async {
                let mut pg = subscribe(&options, &principal, &channel).await?;
                let wake = listener.wake.clone();
                Ok::<_, crate::JobLoomError>(tokio::spawn(async move {
                    loop {
                        while let Ok(Some(_)) = pg.try_recv().await {
                            wake.notify_waiters();
                        }
                        drop(pg);
                        // Recover a fresh LISTEN session after either an I/O
                        // disconnect or a server termination. Subscribers poll
                        // independently throughout the outage.
                        loop {
                            tokio::time::sleep(Duration::from_millis(250)).await;
                            if let Ok(next) = subscribe(&options, &principal, &channel).await {
                                pg = next;
                                // Force a store reconciliation *after* LISTEN,
                                // closing the gap in which hints were lost.
                                wake.notify_waiters();
                                break;
                            }
                        }
                    }
                }))
            })
            .await?;
        Ok(listener)
    }
}
