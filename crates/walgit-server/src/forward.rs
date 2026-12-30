//! Receive-pack forwarding to a push broker (`wal.push_broker_url`): one warm
//! writer that batches the manifest CAS for many small repositories.
//!
//! The request body and broker response are deliberately kept as streams.  A
//! front falls back only before delivery of an ordinary push. Guarded
//! discovery and pushes must reach the broker or fail.
//! A gateway response or loss after connection can follow a committed push;
//! neither permits local replay. Redirects and transport retries are disabled.
//!
//! The hop authenticates with `wal.push_broker_token` (or `WALGIT_BROKER_TOKEN`):
//! a static token the broker lists under `server.auth.tokens` with `write = true`
//! and whose principal is in its `trusted_forwarders`, so the end user's identity
//! travels in `X-Walgit-Principal`. A loopback broker needs no token.

use std::time::Instant;

use axum::{
    body::Body,
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use futures::StreamExt;

use crate::{auth::Principal, repo::RepoRoute};

/// The result of trying to forward one receive-pack body.
pub enum ForwardOutcome {
    /// A broker response was obtained and can be returned to the Git client.
    Response(Response),
    /// No request was delivered; a buffered body may be handled locally.
    Fallback,
    /// Delivery may have occurred. Never replay the body locally.
    Ambiguous,
}

/// Guarded discovery and POST use the same writer, even when a client sets
/// the forwarding marker itself. Refuse a loop rather than writing locally.
pub(crate) async fn guarded(
    broker_url: &str,
    route: &RepoRoute,
    headers: &HeaderMap,
    body: Option<Body>,
    principal: &Principal,
    broker_token: Option<&str>,
) -> Response {
    if headers.contains_key("x-walgit-forwarded") {
        return (StatusCode::BAD_GATEWAY, "push broker forwarding loop").into_response();
    }
    // Never let a configured query or fragment swallow the guarded path.
    if broker_url.contains(['?', '#']) {
        return (StatusCode::BAD_GATEWAY, "invalid push broker URL").into_response();
    }
    let discovery = body.is_none();
    match receive_pack(broker_url, route, headers, body, principal, broker_token).await {
        ForwardOutcome::Response(r) if r.status().is_redirection() => {
            (StatusCode::BAD_GATEWAY, "push broker redirect refused").into_response()
        }
        ForwardOutcome::Response(r) => r,
        ForwardOutcome::Ambiguous if !discovery => (
            StatusCode::BAD_GATEWAY,
            "push broker response lost; outcome unknown; inspect remote refs before retrying",
        )
            .into_response(),
        ForwardOutcome::Fallback | ForwardOutcome::Ambiguous => {
            (StatusCode::SERVICE_UNAVAILABLE, "push broker unavailable").into_response()
        }
    }
}

/// Stream a receive-pack POST or relay its discovery (no body). Only the
/// dispatcher's exact receive paths are used, including any guarded suffix.
#[tracing::instrument(name = "push.forward", skip_all)]
pub async fn receive_pack(
    broker_url: &str,
    route: &RepoRoute,
    headers: &HeaderMap,
    body: Option<Body>,
    principal: &Principal,
    broker_token: Option<&str>,
) -> ForwardOutcome {
    let started = Instant::now();
    let endpoint = format!(
        "{}/{}/{}.git/{}",
        broker_url.trim_end_matches('/'),
        route.id.owner(),
        route.id.name(),
        route.subpath
    );
    let Ok(client) = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .build()
    else {
        return ForwardOutcome::Fallback;
    };
    let mut request = if let Some(body) = body {
        let stream = body
            .into_data_stream()
            .map(|chunk| chunk.map_err(|e| std::io::Error::other(e.to_string())));
        client.post(&endpoint).body(reqwest::Body::wrap_stream(stream))
    } else {
        client.get(&endpoint).query(&[("service", "git-receive-pack")])
    };

    for name in [
        header::CONTENT_TYPE,
        header::CONTENT_ENCODING,
        header::EXPECT,
        header::CONTENT_RANGE,
        header::HeaderName::from_static("git-protocol"),
        header::HeaderName::from_static("x-request-id"),
    ] {
        if let Some(value) = headers.get(&name) {
            request = request.header(name, value);
        }
    }
    request = request.header("X-Walgit-Forwarded", "1");
    if let Ok(value) = HeaderValue::try_from(principal.name.as_str()) {
        request = request.header("X-Walgit-Principal", value);
    }

    if !is_local_broker(broker_url) {
        let token = std::env::var("WALGIT_BROKER_TOKEN")
            .ok()
            .filter(|v| !v.is_empty())
            .or_else(|| broker_token.map(str::to_string).filter(|v| !v.is_empty()));
        if let Some(token) = token {
            request = request.bearer_auth(token);
        } else {
            tracing::warn!(
                elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
                "push broker token unset (wal.push_broker_token / WALGIT_BROKER_TOKEN)"
            );
            return ForwardOutcome::Fallback;
        }
    } else if let Some(token) = broker_token.filter(|v| !v.is_empty()) {
        request = request.bearer_auth(token);
    }

    let response = match request.send().await {
        Ok(response) => response,
        Err(error) => {
            let before_delivery = error.is_connect();
            tracing::warn!(%error, before_delivery, elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX), "push broker request failed");
            return if before_delivery {
                ForwardOutcome::Fallback
            } else {
                ForwardOutcome::Ambiguous
            };
        }
    };
    let status = response.status();
    let response_headers = response.headers().clone();
    let stream = response
        .bytes_stream()
        .map(|chunk| chunk.map_err(|e| std::io::Error::other(e.to_string())));
    let mut builder = Response::builder().status(status);
    for name in [
        header::CONTENT_TYPE,
        header::CONTENT_ENCODING,
        header::CACHE_CONTROL,
        header::ETAG,
        header::RETRY_AFTER,
    ] {
        if let Some(value) = response_headers.get(&name) {
            builder = builder.header(name, value);
        }
    }
    let output = builder
        .body(Body::from_stream(stream))
        .unwrap_or_else(|_| Response::new(Body::empty()));
    let outcome = if status.is_success() { "ok" } else { "error" };
    metrics::counter!("walgit_push_forwarded_total", "outcome" => outcome).increment(1);
    tracing::info!(
        status = status.as_u16(),
        elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        "push broker response streamed"
    );
    ForwardOutcome::Response(output)
}

fn is_local_broker(url: &str) -> bool {
    let Ok(url) = reqwest::Url::parse(url) else {
        return false;
    };
    matches!(url.host_str(), Some("127.0.0.1" | "localhost" | "::1"))
}
