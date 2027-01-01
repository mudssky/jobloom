//! Exactly one EVAL attempt per mutating command. The redis Script helper
//! reloads on NOSCRIPT only. A reconnect never replays in-flight requests.
use std::sync::{Arc, LazyLock, RwLock};
use std::time::Duration;

use chrono::{DateTime, Utc};
use redis::{AsyncConnectionConfig, Client, RedisError, Script, aio::MultiplexedConnection};
use serde::Deserialize;
use serde_json::{Value, json};

use super::wire::{Reply, domain_error, malformed};
use crate::{JobLoomError, RedisConfig, Result, backend::invalid};

static SCRIPT: LazyLock<Script> =
    LazyLock::new(|| Script::new(include_str!("../../../contracts/dispatch.lua")));
const PROBE_INTERVAL: Duration = Duration::from_millis(500);
const OPERATION_TIMEOUT: Duration = Duration::from_secs(3);

type Connection = Arc<MultiplexedConnection>;

/// Only a verified connectivity failure may open local admission. An invalid
/// layout, an ACL rejection or a bad URL must never silently enable it.
enum State {
    Online(Connection),
    Unreachable,
    Refused,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Envelope {
    Error {
        error: String,
    },
    Data {
        data: Value,
        #[serde(default)]
        again: bool,
    },
}

#[derive(Copy, Clone, PartialEq, Eq)]
enum Access {
    Read,
    Write,
}

pub(super) struct Remote {
    client: Client,
    prefix: String,
    state: RwLock<State>,
}

fn unavailable() -> JobLoomError {
    JobLoomError::BackendUnavailable("Redis unavailable".into())
}

impl State {
    fn disconnected(err: &RedisError) -> Self {
        if err.is_timeout() || err.is_connection_dropped() || err.is_connection_refusal() {
            Self::Unreachable
        } else {
            Self::Refused
        }
    }
}

impl Remote {
    fn new(config: &RedisConfig) -> Result<Self> {
        if !(1..=128).contains(&config.key_prefix.len())
            || !config
                .key_prefix
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"_.:-".contains(&c))
            || !(1..=1000).contains(&config.history_limit)
        {
            return Err(invalid("invalid Redis namespace or history limit"));
        }
        let client = Client::open(config.url.as_str()).map_err(|_| invalid("invalid Redis URL"))?;
        Ok(Self {
            client,
            prefix: config.key_prefix.clone(),
            state: RwLock::new(State::Refused),
        })
    }

    // Legacy storage correctly rejects the normal startup probe. This
    // explicit operator path has no probe loop and never publishes a handle.
    pub(super) async fn upgrade(config: &RedisConfig, limit: usize) -> Result<super::RedisUpgrade> {
        let remote = Self::new(config)?;
        let conn = remote.socket().await.map_err(|_| unavailable())?;
        let args = json!({"from_version":"0001", "to_version":"0003", "limit":limit});
        let reply = remote
            .invoke(&conn, "upgrade_storage", &serde_json::to_vec(&args)?)
            .await
            .map_err(|_| JobLoomError::OutcomeUnknown)?;
        decode::<super::RedisUpgrade>(&reply, &args, Access::Write)?
            .ok_or(JobLoomError::OutcomeUnknown)
    }

    pub(super) async fn connect(config: &RedisConfig, allow_fallback: bool) -> Result<Arc<Self>> {
        let remote = Arc::new(Self::new(config)?);
        if let Err(error) = remote.reconnect().await
            && !(allow_fallback && remote.unreachable())
        {
            return Err(error);
        }
        // A weak link lets the backend and socket drop without a supervisor
        // holding them alive after the last JobLoom handle goes away.
        let weak = Arc::downgrade(&remote);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(PROBE_INTERVAL).await;
                let Some(remote) = weak.upgrade() else {
                    break;
                };
                if let Some(conn) = remote.connection() {
                    let _ = remote.probe(&conn).await;
                } else {
                    let _ = remote.reconnect().await;
                }
            }
        });
        Ok(remote)
    }

    fn connection(&self) -> Option<Connection> {
        match &*self.state.read().expect("Redis link poisoned") {
            State::Online(conn) => Some(conn.clone()),
            _ => None,
        }
    }

    pub(super) fn online(&self) -> bool {
        self.connection().is_some()
    }

    pub(super) fn unreachable(&self) -> bool {
        matches!(
            *self.state.read().expect("Redis link poisoned"),
            State::Unreachable
        )
    }

    /// A late failure on an obsolete socket cannot evict its replacement.
    fn invalidate(&self, old: &Connection, failure: State) {
        let mut state = self.state.write().expect("Redis link poisoned");
        if matches!(&*state, State::Online(conn) if Arc::ptr_eq(conn, old)) {
            *state = failure;
        }
    }

    async fn socket(&self) -> redis::RedisResult<Connection> {
        let config = AsyncConnectionConfig::new()
            .set_connection_timeout(Some(OPERATION_TIMEOUT))
            .set_response_timeout(Some(OPERATION_TIMEOUT));
        self.client
            .get_multiplexed_async_connection_with_config(&config)
            .await
            .map(Arc::new)
    }

    async fn reconnect(&self) -> Result<()> {
        let conn = match self.socket().await {
            Ok(conn) => conn,
            Err(error) => {
                *self.state.write().expect("Redis link poisoned") = State::disconnected(&error);
                return Err(unavailable());
            }
        };
        // Do not publish a socket until the dispatcher accepted this
        // namespace, not merely a PING on a misconfigured target.
        let reply = self.invoke(&conn, "time", b"{}").await;
        let state = match reply {
            Ok(reply) => match decode::<DateTime<Utc>>(&reply, &json!({}), Access::Read) {
                Ok(Some(_)) => State::Online(conn),
                result => {
                    *self.state.write().expect("Redis link poisoned") = State::Refused;
                    return Err(result.err().unwrap_or_else(malformed));
                }
            },
            Err(error) => {
                *self.state.write().expect("Redis link poisoned") = State::disconnected(&error);
                return Err(unavailable());
            }
        };
        *self.state.write().expect("Redis link poisoned") = state;
        Ok(())
    }

    async fn probe(&self, conn: &Connection) -> Result<()> {
        match self.invoke(conn, "time", b"{}").await {
            Ok(encoded) => {
                if let Ok(Some(_)) = decode::<DateTime<Utc>>(&encoded, &json!({}), Access::Read) {
                    return Ok(());
                }
                self.invalidate(conn, State::Refused);
            }
            Err(error) => self.invalidate(conn, State::disconnected(&error)),
        }
        Err(unavailable())
    }

    async fn invoke(
        &self,
        conn: &Connection,
        op: &str,
        request: &[u8],
    ) -> redis::RedisResult<Vec<u8>> {
        #[cfg(test)]
        super::super::finish_tests::statement();
        let mut socket = conn.as_ref().clone();
        SCRIPT
            .key(&self.prefix)
            .arg(op)
            .arg(request)
            .invoke_async(&mut socket)
            .await
    }

    pub(super) async fn read<T: Reply>(&self, op: &str, args: Value) -> Result<T> {
        self.call(op, args, Access::Read).await
    }

    pub(super) async fn write<T: Reply>(&self, op: &str, args: Value) -> Result<T> {
        self.call(op, args, Access::Write).await
    }

    async fn call<T: Reply>(&self, op: &str, args: Value, access: Access) -> Result<T> {
        let encoded = serde_json::to_vec(&args)?;
        if encoded.len() > 8 * 1024 * 1024 {
            return Err(invalid("Redis request exceeds 8 MiB"));
        }
        let conn = self.connection().ok_or_else(unavailable)?;
        for _ in 0..64 {
            let response = self.invoke(&conn, op, &encoded).await.map_err(|err| {
                self.invalidate(&conn, State::disconnected(&err));
                if access == Access::Write {
                    JobLoomError::OutcomeUnknown
                } else {
                    unavailable()
                }
            })?;
            if let Some(value) = decode(&response, &args, access)? {
                return Ok(value);
            }
            // Only an explicit successful promotion-only response permits
            // another claim. Never repeat a claim on a timeout or lost reply.
            if op != "claim" {
                return Err(JobLoomError::OutcomeUnknown);
            }
            tokio::task::yield_now().await;
        }
        Err(JobLoomError::RateLimited("Redis promotion budget".into()))
    }
}

fn decode<T: Reply>(bytes: &[u8], args: &Value, access: Access) -> Result<Option<T>> {
    let uncertain = || {
        if access == Access::Write {
            JobLoomError::OutcomeUnknown
        } else {
            malformed()
        }
    };
    match serde_json::from_slice(bytes).map_err(|_| uncertain())? {
        Envelope::Error { error } => Err(domain_error(&error, args)),
        Envelope::Data { data, again: true } if data.as_array().is_some_and(Vec::is_empty) => {
            Ok(None)
        }
        Envelope::Data { again: true, .. } => Err(uncertain()),
        Envelope::Data { data, .. } => T::decode(data).map(Some).map_err(|_| uncertain()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn malformed_mutation_response_never_looks_like_a_safe_retry() {
        for reply in [
            r#"{"data":"truncated"}"#,
            r#"{"data":[1],"again":true}"#,
            "{",
        ] {
            let result = decode::<Vec<String>>(reply.as_bytes(), &json!({}), Access::Write);
            assert_eq!(result.unwrap_err().code(), "outcome_unknown");
        }
        let promote =
            decode::<Vec<String>>(br#"{"data":[],"again":true}"#, &json!({}), Access::Write);
        assert_eq!(promote.unwrap(), None);
        let empty = decode::<Vec<String>>(br#"{"data":[]}"#, &json!({}), Access::Write);
        assert_eq!(empty.unwrap(), Some(Vec::new()));
    }
}
