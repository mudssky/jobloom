#![cfg(feature = "webui")]

use std::borrow::Cow;
use std::net::Ipv4Addr;
use std::time::Duration;

use bytes::Bytes;
use http::{Request, Response, header};
use http_body_util::{BodyExt, Full};
use hyper::{client, server};
use hyper_util::{rt::TokioIo, service::TowerToHyperService};
use jobloom::{JobLoom, JobLoomError, JobStatus, OpsService, Permission, WebUiService};
use rust_embed::Embed;
use serde_json::{Value, json};
use tokio::{
    net::{TcpListener, TcpStream},
    time::timeout,
};
use tower::ServiceExt;

#[derive(Embed)]
#[folder = "webui/"]
struct Bundle;

const CONFIG: &str = "/jobloom-config.json";
const CSP: &str = "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; base-uri 'none'; object-src 'none'; frame-ancestors 'self'; form-action 'none'";

fn request(method: &str, path: &str) -> Request<Full<Bytes>> {
    Request::builder()
        .method(method)
        .uri(path)
        .body(Full::default())
        .unwrap()
}

async fn send(
    service: &WebUiService,
    request: Request<Full<Bytes>>,
    expected: u16,
) -> Response<Bytes> {
    let (parts, body) = service.clone().oneshot(request).await.unwrap().into_parts();
    assert_eq!(parts.status, expected);
    assert_eq!(parts.headers[header::X_CONTENT_TYPE_OPTIONS], "nosniff");
    assert_eq!(parts.headers[header::REFERRER_POLICY], "no-referrer");
    assert_eq!(parts.headers[header::CONTENT_SECURITY_POLICY], CSP);
    assert_eq!(parts.headers["cross-origin-resource-policy"], "same-origin");
    assert!(
        !parts
            .headers
            .contains_key(header::ACCESS_CONTROL_ALLOW_ORIGIN)
    );
    assert!(!parts.headers.contains_key(header::LOCATION));
    Response::from_parts(parts, body.collect().await.unwrap().to_bytes())
}

async fn read_json(service: &WebUiService, req: Request<Full<Bytes>>, status: u16) -> Value {
    let response = send(service, req, status).await;
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    assert_eq!(
        response.headers()[header::CONTENT_TYPE],
        "application/json; charset=utf-8"
    );
    assert!(!String::from_utf8_lossy(response.body()).contains("PRIVATE"));
    serde_json::from_slice(response.body()).unwrap()
}

#[tokio::test]
async fn all_production_resources_are_embedded_and_only_fingerprints_are_immutable() {
    let service = WebUiService::new(OpsService::new(JobLoom::memory()));
    let mut extensions = std::collections::HashSet::new();
    for name in Bundle::iter() {
        let expected = Bundle::get(&name).unwrap().data;
        // The same static data must be available in debug builds, without
        // reading the checkout or the host working directory at run time.
        assert!(matches!(expected, Cow::Borrowed(_)));
        let path = format!("/{name}");
        let get = send(&service, request("GET", &path), 200).await;
        let head = send(&service, request("HEAD", &path), 200).await;
        assert_eq!(head.headers(), get.headers());
        assert!(head.body().is_empty());
        assert_eq!(get.body().as_ref(), expected.as_ref());
        let headers = get.headers();
        assert_eq!(headers[header::CONTENT_LENGTH], expected.len().to_string());
        assert_eq!(
            headers[header::CACHE_CONTROL],
            if name.starts_with("assets/") {
                "public, max-age=31536000, immutable"
            } else {
                "no-store"
            }
        );
        let ext = name.rsplit_once('.').unwrap().1;
        extensions.insert(ext.to_owned());
        let media = match ext {
            "html" => "text/html; charset=utf-8",
            "json" => "application/json; charset=utf-8",
            "txt" => "text/plain; charset=utf-8",
            "svg" => "image/svg+xml",
            "js" => "text/javascript; charset=utf-8",
            "css" => "text/css; charset=utf-8",
            "woff2" => "font/woff2",
            _ => panic!("unexpected production extension"),
        };
        assert_eq!(headers[header::CONTENT_TYPE], media);
    }
    for expected in ["html", "json", "svg", "txt", "css", "js", "woff2"] {
        assert!(extensions.contains(expected));
    }
    let home = send(&service, request("GET", "/?lang=en&theme=dark"), 200).await;
    assert_eq!(home.body().as_ref(), include_bytes!("../webui/index.html"));
    let config = read_json(
        &service,
        request("GET", "/jobloom-config.json?permissions=ops:replay"),
        200,
    )
    .await;
    assert_eq!(
        config,
        json!({"source":"single","layout":"embed","permissions":["ops:read"]})
    );
}

#[tokio::test]
async fn unknown_or_noncanonical_paths_never_become_documents_or_assets() {
    let service = WebUiService::new(OpsService::new(JobLoom::memory()));
    for path in [
        "/not-a-page",
        "/index.html/",
        "/index%2ehtml",
        "//index.html",
        "/./index.html",
        "/assets/../index.html",
        "/assets/%2e%2e/index.html",
        "/assets/%252e%252e/index.html",
        "/assets%2F..%2Findex.html",
        "/%5cindex.html",
        "/%00index.html",
        "/assets/",
        "/%61pi/v1/health",
        "/jobloom-config%2Ejson",
        "/assets/index-nothing0.js",
        "/assets/index.map",
        "/prototype/index.html",
        "/services",
        "/Cargo.toml",
        "/.git/config",
        "/webui/index.html",
        "http://example.org/index.html",
    ] {
        let resp = send(&service, request("GET", path), 404).await;
        assert_eq!(resp.headers()[header::CACHE_CONTROL], "no-store");
        assert!(resp.body().is_empty(), "{path}");
    }
    let unsupported = send(&service, request("POST", "/index.html"), 405).await;
    assert_eq!(unsupported.headers()[header::ALLOW], "GET, HEAD");
    let mut has_body = request("GET", "/");
    *has_body.body_mut() = Full::new(Bytes::from_static(b"unexpected"));
    send(&service, has_body, 400).await;
    for path in [
        "/api/v1/no-such-route",
        "/api/v1/metrics",
        "/api/v1/events",
        "/api/../index.html",
    ] {
        let err = read_json(&service, request("GET", path), 404).await;
        assert_eq!(err["code"], "not_found");
    }
    let err = read_json(&service, request("GET", "/api/v1/jobs/%2f/attempts"), 400).await;
    assert_eq!(err["code"], "invalid_argument");
}

#[tokio::test]
async fn controls_are_display_hints_not_an_authority() {
    let loom = JobLoom::memory();
    let job = loom
        .enqueue("task", "PRIVATE")
        .unwrap()
        .send()
        .await
        .unwrap()
        .job;
    let path = format!("/api/v1/jobs/{}/cancel", job.id);
    let hinted = WebUiService::new(OpsService::new(loom.clone())).with_permissions([
        Permission::Replay,
        Permission::Maintenance,
        Permission::Dispatch,
        Permission::Control,
        Permission::Replay,
    ]);
    let config = read_json(&hinted, request("GET", CONFIG), 200).await;
    assert_eq!(
        config["permissions"],
        json!([
            "ops:read",
            "ops:control",
            "ops:replay",
            "ops:maintenance",
            "ops:dispatch"
        ])
    );
    read_json(&hinted, request("POST", "/api/v1/maintenance/expire"), 403).await;
    let denied = read_json(&hinted, request("POST", &path), 403).await;
    assert_eq!(denied["code"], "forbidden");
    assert_eq!(
        loom.backend().get_job(&job.id).await.unwrap().status,
        JobStatus::Pending
    );

    let ops =
        OpsService::new(loom.clone()).with_writes().with_authorizer(
            |parts, permission| match parts.extensions.get::<Permission>() {
                Some(granted) if *granted == permission => Ok(()),
                Some(_) => Err(JobLoomError::Forbidden),
                None => Err(JobLoomError::Unauthorized),
            },
        );
    let service = WebUiService::new(ops).with_permissions([Permission::Control]);
    let config = read_json(&service, request("GET", CONFIG), 200).await;
    assert_eq!(config["permissions"], json!(["ops:read", "ops:control"]));
    assert_eq!(
        send(&service, request("GET", "/api/v1/health"), 401)
            .await
            .headers()[header::WWW_AUTHENTICATE],
        "Bearer"
    );
    let mut req = request("POST", &path);
    req.extensions_mut().insert(Permission::Read);
    read_json(&service, req, 403).await;
    let mut req = request("POST", &path);
    req.extensions_mut().insert(Permission::Control);
    assert_eq!(read_json(&service, req, 200).await["status"], "cancelled");
    assert_eq!(
        loom.backend().get_job(&job.id).await.unwrap().status,
        JobStatus::Cancelled
    );
}

#[tokio::test]
async fn console_and_real_ops_data_share_one_http_listener() {
    timeout(Duration::from_secs(5), async {
        let loom = JobLoom::memory();
        loom.enqueue("fetch", "PRIVATE")
            .unwrap()
            .send()
            .await
            .unwrap();
        loom.enqueue("other", "PRIVATE")
            .unwrap()
            .send()
            .await
            .unwrap();
        let service = WebUiService::new(OpsService::new(loom));
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let host = listener.local_addr().unwrap();
        let client_socket = TcpStream::connect(host).await.unwrap();
        let (incoming, _) = listener.accept().await.unwrap();
        let server = tokio::spawn(
            server::conn::http1::Builder::new()
                .serve_connection(TokioIo::new(incoming), TowerToHyperService::new(service)),
        );
        let (mut sender, conn) = client::conn::http1::handshake(TokioIo::new(client_socket))
            .await
            .unwrap();
        let connection = tokio::spawn(conn);
        for (path, expected) in [
            ("/", 200),
            ("/api/v1/jobs?job_type=fetch", 200),
            ("/api/v1/no-such-route", 404),
        ] {
            let mut req = request("GET", path);
            req.headers_mut()
                .insert(header::HOST, host.to_string().parse().unwrap());
            let response = sender.send_request(req).await.unwrap();
            let status = response.status();
            assert_eq!(status, expected, "{path}");
            let data = response.into_body().collect().await.unwrap().to_bytes();
            if path == "/" {
                assert_eq!(data.as_ref(), include_bytes!("../webui/index.html"));
            } else {
                let value = serde_json::from_slice::<Value>(&data).unwrap();
                assert!(!value.to_string().contains("PRIVATE"));
                if status == 200 {
                    assert_eq!(value["jobs"].as_array().unwrap().len(), 1);
                    assert_eq!(value["jobs"][0]["job_type"], "fetch");
                } else {
                    assert_eq!(value["code"], "not_found");
                }
            }
        }
        drop(sender);
        connection.await.unwrap().unwrap();
        server.await.unwrap().unwrap();
    })
    .await
    .unwrap();
}

#[cfg(feature = "axum")]
#[tokio::test]
async fn axum_nesting_preserves_mount_local_navigation_and_does_not_capture_other_paths() {
    let ui = WebUiService::new(OpsService::new(JobLoom::memory()));
    let app = axum::Router::new().nest("/_jobloom/", ui.into_router());
    for (path, status) in [
        ("/_jobloom/", 200),
        ("/_jobloom", 404),
        ("/_jobloom/jobloom-config.json", 200),
        ("/_jobloom/api/v1/health", 200),
        ("/_jobloom/missing", 404),
        ("/_jobloom/%2e%2e/index.html", 404),
        ("/_jobloom//index.html", 404),
        ("/api/v1/health", 404),
        ("/", 404),
    ] {
        let req = Request::get(path).body(axum::body::Body::empty()).unwrap();
        let reply = app.clone().oneshot(req).await.unwrap();
        assert_eq!(reply.status(), status, "{path}");
    }
}
