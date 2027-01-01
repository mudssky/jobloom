//! Optional same-origin console bundled into both debug and release builds.
//!
//! Serve at a slash-terminated mount and strip the host prefix before
//! forwarding to this service, e.g. nest it under `/_jobloom/`. The caller
//! provides the existing Ops authentication and authorization boundary.
//! Mounting this adapter starts neither a worker nor a network listener.

use std::borrow::Cow;
use std::convert::Infallible;
use std::task::{Context, Poll};

use bytes::Bytes;
use http::{Method, Request, Response, StatusCode, Version, header};
use http_body_util::{BodyExt, Full};
use rust_embed::Embed;
use tower::Service;

use crate::{BoxFuture, OpsService, Permission};

#[derive(Embed)]
#[folder = "webui/"]
struct Assets;

const CSP: &str = "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; base-uri 'none'; object-src 'none'; frame-ancestors 'self'; form-action 'none'";
const IMMUTABLE: &str = "public, max-age=31536000, immutable";
type BodyError = Box<dyn std::error::Error + Send + Sync>;

/// Cloneable Tower service combining the public console assets and an
/// independently authorized [OpsService]. Unknown paths never return HTML.
///
/// ```
/// use jobloom::{JobLoom, OpsService, WebUiService};
/// let ui = WebUiService::new(OpsService::new(JobLoom::memory()));
/// ```
#[derive(Clone)]
#[must_use]
pub struct WebUiService {
    ops: OpsService,
    config: Option<Bytes>,
}

impl WebUiService {
    /// Use the bundled single-service, embedded, read-only bootstrap.
    pub fn new(ops: OpsService) -> Self {
        Self { ops, config: None }
    }

    /// Advertise extra interface controls, in addition to read. No hint
    /// changes the attached Ops controller or grants any permission.
    pub fn with_permissions(mut self, grants: impl IntoIterator<Item = Permission>) -> Self {
        let (mut control, mut replay, mut maintenance, mut dispatch) = (false, false, false, false);
        for permission in grants {
            match permission {
                Permission::Read => {}
                Permission::Control => control = true,
                Permission::Replay => replay = true,
                Permission::Maintenance => maintenance = true,
                Permission::Dispatch => dispatch = true,
            }
        }
        self.config = (control || replay || maintenance || dispatch).then(|| {
            let mut permissions = vec![Permission::Read.as_str()];
            if control {
                permissions.push(Permission::Control.as_str());
            }
            if replay {
                permissions.push(Permission::Replay.as_str());
            }
            if maintenance {
                permissions.push(Permission::Maintenance.as_str());
            }
            if dispatch {
                permissions.push(Permission::Dispatch.as_str());
            }
            let config = serde_json::json!({
                "source":"single", "layout":"embed", "permissions":permissions
            });
            Bytes::from(config.to_string())
        });
        self
    }

    /// Serve a request relative to the host mount. The exact Ops request
    /// (including identity extensions and the unmodified query) is forwarded
    /// to the original service. Assets never share the resource-ID decoder.
    pub async fn handle<B>(&self, req: Request<B>) -> Response<Full<Bytes>>
    where
        B: BodyExt<Data = Bytes> + Send,
        B::Error: Into<BodyError>,
    {
        let path = req.uri().path();
        // A mounted service accepts origin-form paths, not HTTP/1 proxy
        // targets. HTTP/2 and later legitimately carry :authority/:scheme.
        let absolute_http1 = matches!(
            req.version(),
            Version::HTTP_09 | Version::HTTP_10 | Version::HTTP_11
        ) && req.uri().authority().is_some();
        let mut response = if absolute_http1 || normalized_mount(&req) {
            missing()
        } else if path == "/api" || path.starts_with("/api/") {
            self.ops.handle(req).await
        } else {
            self.asset(&req)
        };
        let headers = response.headers_mut();
        headers.insert(
            header::X_CONTENT_TYPE_OPTIONS,
            header::HeaderValue::from_static("nosniff"),
        );
        headers.insert(
            header::REFERRER_POLICY,
            header::HeaderValue::from_static("no-referrer"),
        );
        headers.insert(
            header::CONTENT_SECURITY_POLICY,
            header::HeaderValue::from_static(CSP),
        );
        headers.insert(
            "cross-origin-resource-policy",
            header::HeaderValue::from_static("same-origin"),
        );
        response
    }

    fn asset<B: BodyExt>(&self, req: &Request<B>) -> Response<Full<Bytes>> {
        let path = req.uri().path();
        let method = req.method();
        // Do not trim, decode, case-fold or normalize a request path. Only
        // one exact leading slash and the root document alias are accepted.
        let name = match path {
            "/" => "index.html",
            other => other.strip_prefix('/').unwrap_or_default(),
        };
        let Some((media, bytes)) = self.lookup(name) else {
            return missing();
        };
        let resp = Response::builder().header(header::CACHE_CONTROL, "no-store");
        if method != Method::GET && method != Method::HEAD {
            return resp
                .status(StatusCode::METHOD_NOT_ALLOWED)
                .header(header::ALLOW, "GET, HEAD")
                .body(Full::default())
                .expect("static headers");
        }
        if !req.body().is_end_stream()
            || req.headers().contains_key(header::TRANSFER_ENCODING)
            || req
                .headers()
                .get_all(header::CONTENT_LENGTH)
                .iter()
                .any(|v| v != "0")
        {
            return resp
                .status(StatusCode::BAD_REQUEST)
                .body(Full::default())
                .expect("static headers");
        }
        let cache = if name.starts_with("assets/") {
            IMMUTABLE
        } else {
            "no-store"
        };
        Response::builder()
            .header(header::CONTENT_TYPE, media)
            .header(header::CACHE_CONTROL, cache)
            .header(header::CONTENT_LENGTH, bytes.len())
            .body(Full::new(if method == Method::HEAD {
                Bytes::new()
            } else {
                bytes
            }))
            .expect("static asset headers")
    }

    fn lookup(&self, name: &str) -> Option<(&'static str, Bytes)> {
        let media = match name {
            "index.html" => "text/html; charset=utf-8",
            "jobloom-config.json" => {
                let json = "application/json; charset=utf-8";
                if let Some(config) = &self.config {
                    return Some((json, config.clone()));
                }
                json
            }
            "loom.svg" => "image/svg+xml",
            "NOTICE.txt" | "OFL.txt" | "shadcn-LICENSE.txt" => "text/plain; charset=utf-8",
            _ => fingerprinted_media(name)?,
        };
        let bytes = match Assets::get(name)?.data {
            Cow::Borrowed(data) => Bytes::from_static(data),
            Cow::Owned(data) => Bytes::from(data),
        };
        Some((media, bytes))
    }

    /// Optional Axum forwarding shell. Keep the trailing slash on the
    /// mount so the document's relative links resolve inside the console.
    ///
    /// ```
    /// use jobloom::{JobLoom, OpsService, WebUiService};
    /// let ui = WebUiService::new(OpsService::new(JobLoom::memory()));
    /// let app: axum::Router = axum::Router::new().nest("/_jobloom/", ui.into_router());
    /// ```
    #[cfg(feature = "axum")]
    pub fn into_router(self) -> axum::Router {
        axum::Router::new().fallback_service(self)
    }
}

// Axum can consume the second slash in "/prefix//file" when stripping a
// slash-terminated mount. Do not let this turn an alias into a valid route.
fn normalized_mount<B>(_req: &Request<B>) -> bool {
    #[cfg(feature = "axum")]
    if let Some(original) = _req.extensions().get::<axum::extract::OriginalUri>() {
        return original
            .path()
            .strip_suffix(_req.uri().path())
            .is_some_and(|prefix| prefix.ends_with('/'));
    }
    false
}

fn missing() -> Response<Full<Bytes>> {
    Response::builder()
        .header(header::CACHE_CONTROL, "no-store")
        .status(StatusCode::NOT_FOUND)
        .body(Full::default())
        .expect("static headers")
}

// Match only direct children of assets/ with the build fingerprint grammar.
// A hash itself can contain hyphens, so splitting at the last '-' is wrong.
fn fingerprinted_media(name: &str) -> Option<&'static str> {
    let (stem, extension) = name.strip_prefix("assets/")?.rsplit_once('.')?;
    if !stem
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        || !stem
            .bytes()
            .enumerate()
            .any(|(i, b)| i > 0 && b == b'-' && stem.len() - i > 8)
    {
        return None;
    }
    match extension {
        "js" => Some("text/javascript; charset=utf-8"),
        "css" => Some("text/css; charset=utf-8"),
        "woff2" => Some("font/woff2"),
        _ => None,
    }
}

impl<B> Service<Request<B>> for WebUiService
where
    B: BodyExt<Data = Bytes> + Send + 'static,
    B::Error: Into<BodyError>,
{
    type Response = Response<Full<Bytes>>;
    type Error = Infallible;
    type Future = BoxFuture<'static, std::result::Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: Request<B>) -> Self::Future {
        let service = self.clone();
        Box::pin(async move { Ok(service.handle(req).await) })
    }
}
