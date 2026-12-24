//! Front server for the incremental Rust port of Cube. Every route is proxied to
//! the Node server until it is ported; identical in-flight `/v1/load` requests
//! are collapsed into one upstream call. Nothing is cached after completion.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    body::{to_bytes, Body, Bytes},
    extract::{Request, State},
    http::{header, request::Parts, HeaderMap, Method, StatusCode},
    response::{IntoResponse, Response},
    Router,
};
use futures::future::{BoxFuture, FutureExt, Shared};

const MAX_LOAD_BODY: usize = 50 * 1024 * 1024;
const LOAD_TIMEOUT: Duration = Duration::from_secs(600);

/// Per-request tracing headers: they differ between otherwise identical queries.
// ponytail: coalesced callers get the leader's requestId in the response body.
const TRACE_HEADERS: [&str; 3] = ["x-request-id", "traceparent", "tracestate"];

type Buffered = Result<(StatusCode, HeaderMap, Bytes), String>;
type Flight = Shared<BoxFuture<'static, Buffered>>;

struct Proxy {
    client: reqwest::Client,
    upstream: String,
    // ponytail: one global lock, held only for map lookups; shard if it shows in a profile.
    in_flight: Mutex<HashMap<Vec<u8>, Flight>>,
}

pub fn app(upstream: &str) -> Router {
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .connect_timeout(Duration::from_secs(10))
        .build()
        .expect("http client");
    Router::new().fallback(handle).with_state(Arc::new(Proxy {
        client,
        upstream: upstream.trim_end_matches('/').to_string(),
        in_flight: Mutex::default(),
    }))
}

async fn handle(State(proxy): State<Arc<Proxy>>, req: Request) -> Response {
    let (mut parts, body) = req.into_parts();
    strip_hop_by_hop(&mut parts.headers);

    let path = parts.uri.path();
    // ponytail: assumes the default base path suffix; a custom basePath still matches.
    let is_load =
        path.ends_with("/v1/load") && (parts.method == Method::GET || parts.method == Method::POST);

    if !is_load {
        let body = reqwest::Body::wrap_stream(body.into_data_stream());
        return match proxy.send(&parts, body).send().await {
            Ok(res) => {
                let status = res.status();
                let mut headers = res.headers().clone();
                strip_hop_by_hop(&mut headers);
                (status, headers, Body::from_stream(res.bytes_stream())).into_response()
            }
            Err(e) => bad_gateway(&e.to_string()),
        };
    }

    let Ok(body) = to_bytes(body, MAX_LOAD_BODY).await else {
        return (StatusCode::PAYLOAD_TOO_LARGE, "request body too large").into_response();
    };
    match proxy.coalesced(parts, body).await {
        Ok(res) => res.into_response(),
        Err(e) => bad_gateway(&e),
    }
}

impl Proxy {
    fn send(&self, parts: &Parts, body: impl Into<reqwest::Body>) -> reqwest::RequestBuilder {
        let path = parts.uri.path_and_query().map_or("/", |p| p.as_str());
        self.client
            .request(parts.method.clone(), format!("{}{}", self.upstream, path))
            .headers(parts.headers.clone())
            .body(body)
    }

    fn coalesced(self: Arc<Self>, parts: Parts, body: Bytes) -> Flight {
        let key = flight_key(&parts, &body);
        let mut in_flight = self.in_flight.lock().unwrap();
        if let Some(flight) = in_flight.get(&key) {
            return flight.clone();
        }

        // Spawned, so the upstream call finishes even if the first caller disconnects.
        let proxy = self.clone();
        let task_key = key.clone();
        let task = tokio::spawn(async move {
            let result = proxy.fetch(&parts, body).await;
            proxy.in_flight.lock().unwrap().remove(&task_key);
            result
        });
        let proxy = self.clone();
        let failed_key = key.clone();
        let flight = async move {
            task.await.unwrap_or_else(|e| {
                proxy.in_flight.lock().unwrap().remove(&failed_key);
                Err(e.to_string())
            })
        }
        .boxed()
        .shared();
        in_flight.insert(key, flight.clone());
        flight
    }

    async fn fetch(&self, parts: &Parts, body: Bytes) -> Buffered {
        let res = self
            .send(parts, body)
            .timeout(LOAD_TIMEOUT)
            .send()
            .await
            .map_err(|e| e.to_string())?;
        let status = res.status();
        let mut headers = res.headers().clone();
        strip_hop_by_hop(&mut headers);
        let body = res.bytes().await.map_err(|e| e.to_string())?;
        Ok((status, headers, body))
    }
}

/// Exact request identity. Every header except tracing ones is included, so
/// different tokens or tenants (Host, custom headers) never share a response.
fn flight_key(parts: &Parts, body: &[u8]) -> Vec<u8> {
    let mut headers: Vec<(&str, &[u8])> = parts
        .headers
        .iter()
        .map(|(name, value)| (name.as_str(), value.as_bytes()))
        .filter(|(name, _)| !TRACE_HEADERS.contains(name))
        .collect();
    headers.sort();

    let mut key = Vec::with_capacity(body.len() + 512);
    let mut push = |part: &[u8]| {
        key.extend_from_slice(&(part.len() as u64).to_le_bytes());
        key.extend_from_slice(part);
    };
    push(parts.method.as_str().as_bytes());
    push(parts.uri.to_string().as_bytes());
    for (name, value) in headers {
        push(name.as_bytes());
        push(value);
    }
    push(body);
    key
}

fn strip_hop_by_hop(headers: &mut HeaderMap) {
    let listed: Vec<String> = headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .map(|v| v.trim().to_ascii_lowercase())
        .collect();
    for name in listed {
        headers.remove(name.as_str());
    }
    for name in [
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "proxy-connection",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
    ] {
        headers.remove(name);
    }
}

fn bad_gateway(error: &str) -> Response {
    eprintln!("upstream error: {error}");
    (StatusCode::BAD_GATEWAY, "upstream unavailable").into_response()
}
