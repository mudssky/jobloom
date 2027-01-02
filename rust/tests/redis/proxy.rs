//! A per-test loopback proxy. Only this test's TCP streams are affected;
//! Redis itself and connections from other tests are never interrupted.
use std::io;
use std::net::Ipv4Addr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};

use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinHandle;

pub struct Proxy {
    url: String,
    enabled: watch::Sender<bool>,
    drop_write: Arc<AtomicBool>,
    admissions: Arc<AtomicUsize>,
    cooldown: Arc<Cooldown>,
    dispatch: Arc<DispatchFault>,
    listener: JoinHandle<()>,
}

#[derive(Default)]
struct DispatchFault {
    armed: AtomicBool,
    submissions: AtomicUsize,
    commits: AtomicUsize,
}

#[derive(Default)]
struct Cooldown {
    replies: AtomicUsize,
    earliest_ms: AtomicI64,
}

impl Drop for Proxy {
    fn drop(&mut self) {
        self.enabled.send_replace(false);
        self.listener.abort();
    }
}

impl Proxy {
    pub async fn new(url: &str, online: bool) -> Self {
        let mut url = redis::parse_redis_url(url).expect("a Redis test URL");
        assert!(
            url.scheme() == "redis",
            "the fault proxy requires a non-TLS test endpoint"
        );
        let address = (
            url.host_str().expect("Redis test host").to_owned(),
            url.port().unwrap_or(6379),
        );
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        url.set_host(Some(&Ipv4Addr::LOCALHOST.to_string()))
            .unwrap();
        url.set_port(Some(listener.local_addr().unwrap().port()))
            .unwrap();
        let (enabled, readiness) = watch::channel(online);
        let drop_write = Arc::new(AtomicBool::new(false));
        let admissions = Arc::new(AtomicUsize::new(0));
        let cooldown = Arc::new(Cooldown::default());
        let arm = cooldown.clone();
        let dispatch = Arc::new(DispatchFault::default());
        let relay = dispatch.clone();
        let (fault, count) = (drop_write.clone(), admissions.clone());
        let listener = tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let mut mode = readiness.clone();
                if !*mode.borrow_and_update() {
                    continue;
                }
                let (host, port) = address.clone();
                let (fault, count) = (fault.clone(), count.clone());
                let arm = arm.clone();
                let gate = relay.clone();
                tokio::spawn(async move {
                    let Ok(remote) = TcpStream::connect((host.as_str(), port)).await else {
                        return;
                    };
                    let _ = client.set_nodelay(true);
                    let _ = remote.set_nodelay(true);
                    let (mut incoming, mut outgoing) = client.into_split();
                    let (upstream, mut commands) = remote.into_split();
                    tokio::select! {
                        _ = mode.changed() => {},
                        _ = forward_requests(&mut incoming,&mut commands,&gate) => {},
                        _ = forward_replies(upstream,&mut outgoing,&fault,&count,&arm,&gate) => {},
                    }
                });
            }
        });
        Self {
            url: url.to_string(),
            enabled,
            drop_write,
            admissions,
            cooldown,
            dispatch,
            listener,
        }
    }

    pub fn url(&self) -> String {
        self.url.clone()
    }

    pub fn online(&self, online: bool) {
        self.enabled.send_replace(online);
    }

    pub fn drop_next_write_reply(&self) {
        self.drop_write.store(true, Ordering::SeqCst);
    }

    pub fn drop_dispatch_reply(&self) {
        self.dispatch.armed.store(true, Ordering::SeqCst);
    }
    pub fn dispatch_counts(&self) -> (usize, usize) {
        (
            self.dispatch.submissions.load(Ordering::SeqCst),
            self.dispatch.commits.load(Ordering::SeqCst),
        )
    }

    pub fn drop_cooldown_reply(&self, earliest_ms: i64) {
        self.cooldown
            .earliest_ms
            .store(earliest_ms, Ordering::SeqCst);
    }

    pub fn cooldown_replies(&self) -> usize {
        self.cooldown.replies.load(Ordering::SeqCst)
    }

    pub fn admission_count(&self) -> usize {
        self.admissions.load(Ordering::SeqCst)
    }
}

// Count the actual operation arguments of RESP requests, not only
// successful replies. NOSCRIPT is warmed by the initial time probe.
async fn forward_requests(
    client: &mut tokio::net::tcp::OwnedReadHalf,
    db: &mut tokio::net::tcp::OwnedWriteHalf,
    gate: &DispatchFault,
) -> io::Result<()> {
    let mut input = BufReader::new(client);
    let mut line = Vec::new();
    loop {
        line.clear();
        if input.read_until(b'\n', &mut line).await? == 0 {
            return Ok(());
        }
        if let Some(size) = line
            .strip_prefix(b"$")
            .and_then(|s| std::str::from_utf8(s).ok())
            .and_then(|s| s.trim().parse::<usize>().ok())
        {
            if size > 16 * 1024 * 1024 {
                return Err(io::ErrorKind::InvalidData.into());
            }
            let pos = line.len();
            line.resize(pos + size + 2, 0);
            input.read_exact(&mut line[pos..]).await?;
            if matches!(
                &line[pos..pos + size],
                b"dispatch_schedule" | b"complete" | b"commit_step"
            ) {
                gate.submissions.fetch_add(1, Ordering::SeqCst);
            }
        }
        db.write_all(&line).await?;
    }
}

/// The redis protocol frames a bulk response as "$size CRLF data CRLF".
/// Only disconnect after receiving the complete successful JobLoom result,
/// not at some arbitrary point before the server has applied the write.
async fn forward_replies(
    upstream: tokio::net::tcp::OwnedReadHalf,
    outgoing: &mut tokio::net::tcp::OwnedWriteHalf,
    fault: &AtomicBool,
    count: &AtomicUsize,
    cooldown: &Cooldown,
    dispatch: &DispatchFault,
) -> io::Result<()> {
    let mut upstream = BufReader::new(upstream);
    let mut header = Vec::new();
    loop {
        header.clear();
        if upstream.read_until(b'\n', &mut header).await? == 0 {
            break;
        }
        let length = header
            .strip_prefix(b"$")
            .and_then(|s| std::str::from_utf8(s).ok())
            .and_then(|s| s.trim().parse::<usize>().ok());
        if let Some(size) = length {
            if size > 16 * 1024 * 1024 {
                return Err(io::ErrorKind::InvalidData.into());
            }
            let mut bytes = vec![0; size + 2];
            upstream.read_exact(&mut bytes).await?;
            if let Ok(reply) = serde_json::from_slice::<Value>(&bytes[..size]) {
                let data = &reply["data"];
                let delivered = data["outcome"] == "enqueued" && data["job_id"].is_string();
                let settled = data["status"] == "completed" && data["run_id"].is_string();
                let step = data == true;
                if (delivered || settled || step) && dispatch.armed.swap(false, Ordering::SeqCst) {
                    dispatch.commits.fetch_add(1, Ordering::SeqCst);
                    break;
                }
                // Only the armed test issues a scalar mutation. Distinguish
                // its future gate from concurrent Redis TIME probes.
                let at = cooldown.earliest_ms.load(Ordering::SeqCst);
                if at > 0 && data.as_i64().is_some_and(|t| t >= at) {
                    cooldown.replies.fetch_add(1, Ordering::SeqCst);
                    break;
                }
                let admission = data.get("deduplicated").is_some();
                if admission {
                    count.fetch_add(1, Ordering::SeqCst);
                }
                // Arm only immediately before the selected mutation. Ignore
                // probes, NOSCRIPT and protocol negotiation.
                let cleanup = data["schedule_runs"].is_number() && data["jobs"].is_number();
                let batch = data.is_array() && data[0]["status"] == "pending";
                let callback = data["target_kind"] == "callback" && data["revision"].is_number();
                if (admission || cleanup || batch || callback)
                    && fault.swap(false, Ordering::SeqCst)
                {
                    break;
                }
            }
            outgoing.write_all(&header).await?;
            outgoing.write_all(&bytes).await?;
        } else {
            outgoing.write_all(&header).await?;
        }
    }
    Ok(())
}
