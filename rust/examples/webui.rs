//! Loopback-only host example: cargo run --features webui --example webui.
//! Also enable axum to serve the same mount through a nested Axum router.
//! Read-only unless JOBLOOM_WEBUI_TOKEN is supplied. Send a newline to exit.

use std::convert::Infallible;
use std::io::{self, Write};
use std::net::{Ipv4Addr, SocketAddr};

use http::{Request, Response, StatusCode, header};
use hyper::{body::Incoming, server::conn::http1};
use hyper_util::{rt::TokioIo, service::TowerToHyperService};
use jobloom::{
    JobLoom, JobLoomError, OpsService, Permission, ScheduleDef, SubmitRunItem, SubmitRunRequest,
    WebUiService,
};
use serde_json::json;
use tokio::{net::TcpListener, task::JoinSet};

const MOUNT: &str = "/_jobloom";

#[cfg(feature = "axum")]
type Mount = axum::Router;
#[cfg(feature = "axum")]
type OutputBody = axum::body::Body;
#[cfg(not(feature = "axum"))]
type Mount = WebUiService;
#[cfg(not(feature = "axum"))]
type OutputBody = http_body_util::Full<bytes::Bytes>;

async fn console() -> jobloom::Result<WebUiService> {
    let loom = JobLoom::memory();
    // Standalone and batched inputs are real Memory admissions; no Worker
    // is needed to inspect them or to accept the registered manual trigger.
    loom.enqueue("catalog.refresh", json!({"page":1}))?
        .send()
        .await?;
    loom.submit_run(SubmitRunRequest::new(
        "media.inspect",
        vec![
            SubmitRunItem::new(json!({"item":1})),
            SubmitRunItem::new(json!({"item":2})),
        ],
    ))
    .await?;
    loom.register_schedule(ScheduleDef::every("library.scan", 3600), || async {
        Ok(None)
    })
    .await?;

    let ops = OpsService::new(loom);
    let Ok(token) = std::env::var("JOBLOOM_WEBUI_TOKEN") else {
        return Ok(WebUiService::new(ops));
    };
    if token.is_empty() || token.len() > 8192 || !token.bytes().all(|b| b.is_ascii_graphic()) {
        return Ok(WebUiService::new(ops));
    }
    let expected = format!("Bearer {token}");
    let ops = ops.with_writes().with_authorizer(move |parts, permission| {
        // This sample advertises only control and replay, not expiry or dispatch.
        if matches!(permission, Permission::Maintenance | Permission::Dispatch) {
            return Err(JobLoomError::Forbidden);
        }
        let mut credentials = parts.headers.get_all(header::AUTHORIZATION).iter();
        if permission == Permission::Read
            || (credentials
                .next()
                .is_some_and(|v| v.as_bytes() == expected.as_bytes())
                && credentials.next().is_none())
        {
            Ok(())
        } else {
            Err(JobLoomError::Unauthorized)
        }
    });
    Ok(WebUiService::new(ops).with_permissions([Permission::Control, Permission::Replay]))
}

async fn serve(
    ui: Mount,
    local: SocketAddr,
    request: Request<Incoming>,
) -> Result<Response<OutputBody>, Infallible> {
    let reject = |status| {
        Response::builder()
            .status(status)
            .header(header::CACHE_CONTROL, "no-store")
            .body(OutputBody::default())
            .unwrap()
    };
    // Only the advertised loopback origin can use this example. Deployment
    // hosts own their mount, trusted identity and CSRF policy.
    let headers = request.headers();
    let mut host = headers.get_all(header::HOST).iter();
    if request.uri().authority().is_some()
        || !host.next().is_some_and(|h| h == local.to_string().as_str())
        || host.next().is_some()
        || headers
            .get_all(header::ORIGIN)
            .iter()
            .any(|h| h != format!("http://{local}").as_str())
    {
        return Ok(reject(StatusCode::FORBIDDEN));
    }
    #[cfg(feature = "axum")]
    {
        tower::ServiceExt::oneshot(ui, request).await
    }
    #[cfg(not(feature = "axum"))]
    {
        let mut request = request;
        let Some(relative) = request
            .uri()
            .path_and_query()
            .and_then(|v| v.as_str().strip_prefix(MOUNT))
            .filter(|s| s.starts_with('/'))
            .and_then(|s| http::Uri::builder().path_and_query(s).build().ok())
        else {
            return Ok(reject(StatusCode::NOT_FOUND));
        };
        *request.uri_mut() = relative;
        Ok(ui.handle(request).await)
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let ui = console().await?;
    #[cfg(feature = "axum")]
    let ui = axum::Router::new().nest("/_jobloom/", ui.into_router());
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let local = listener.local_addr()?;
    let service = TowerToHyperService::new(tower::service_fn(move |request| {
        serve(ui.clone(), local, request)
    }));
    let mut peers = JoinSet::new();
    println!("http://{local}{MOUNT}/");
    io::stdout().flush()?;
    let mut stop = tokio::task::spawn_blocking(|| io::stdin().read_line(&mut String::new()));
    loop {
        tokio::select! {
            biased;
            done = &mut stop => {
                done??;
                break;
            }
            _ = peers.join_next(), if !peers.is_empty() => {}
            inbound = listener.accept(), if peers.len() < 64 => {
                let (socket, _) = inbound?;
                let service = service.clone();
                peers.spawn(async move {
                    let _ = http1::Builder::new().serve_connection(TokioIo::new(socket), service).await;
                });
            }
        }
    }
    peers.shutdown().await;
    Ok(())
}
