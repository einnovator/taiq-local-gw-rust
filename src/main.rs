use axum::{body::{Body, Bytes}, extract::{Path, State}, http::{HeaderMap, HeaderValue, Method, StatusCode}, response::{IntoResponse, Response}, routing::get, Router};
use chrono::{DateTime, Utc};
use futures_util::StreamExt;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{collections::HashMap, env, fs, sync::Arc, time::Duration};
use subtle::ConstantTimeEq;
use tower_http::cors::{Any, CorsLayer};
mod grpc_bridge;
mod tracing;

#[derive(Clone, Deserialize)]
struct Config {
    endpoint_id: String,
    upstream_url: String,
    #[serde(default = "default_health")]
    upstream_health: String,
    token_hashes: Vec<String>,
    #[serde(default)]
    token_expires: HashMap<String, Option<String>>,
    #[serde(default = "default_paths")]
    allowed_paths: Vec<String>,
    #[serde(default)]
    cors_origins: Vec<String>,
    #[serde(default)]
    traces: tracing::TraceConfig,
}
fn default_health() -> String { "/health".into() }
fn default_paths() -> Vec<String> { ["v1/chat/completions", "v1/completions", "v1/embeddings", "v1/models", "v1/messages", "api/generate", "api/chat", "api/embed", "api/tags"].map(str::to_owned).to_vec() }

fn load_config() -> Result<Config, String> {
    let cfg: Config = if let Ok(path) = env::var("TAIQ_GATEWAY_CONFIG_FILE") {
        let contents = fs::read(&path).map_err(|e| e.to_string())?;
        if path.ends_with(".yaml") || path.ends_with(".yml") { serde_yaml::from_slice(&contents).map_err(|e| e.to_string())? }
        else { serde_json::from_slice(&contents).map_err(|e| e.to_string())? }
    } else if let Ok(json) = env::var("TAIQ_GATEWAY_CONFIG_JSON") {
        serde_json::from_str(&json).map_err(|e| e.to_string())?
    } else if env::var("TAIQ_BOOTSTRAP_JSON").is_err() && fs::metadata("config/config.yaml").is_ok() {
        let contents = fs::read("config/config.yaml").map_err(|e| e.to_string())?;
        serde_yaml::from_slice(&contents).map_err(|e| e.to_string())?
    } else {
        let legacy = env::var("TAIQ_BOOTSTRAP_JSON").map_err(|e| e.to_string())?;
        let values: serde_json::Value = serde_json::from_str(&legacy).map_err(|e| e.to_string())?;
        let (id, value) = values.as_object().and_then(|v| v.iter().next()).ok_or("Missing bootstrap endpoint")?;
        let port = env::var("TAIQ_ENGINE_PORT").map_err(|e| e.to_string())?;
        let mut value = value.clone();
        value["endpoint_id"] = id.clone().into();
        value["upstream_url"] = format!("http://127.0.0.1:{port}").into();
        value["upstream_health"] = env::var("TAIQ_ENGINE_HEALTH").unwrap_or_else(|_| "/health".into()).into();
        value["allowed_paths"] = serde_json::json!(["v1/chat/completions", "v1/completions", "v1/embeddings", "v1/models", "v1/messages", "api/generate", "api/chat", "api/embed", "api/tags", format!("endpoints/{id}/infer")]);
        value["cors_origins"] = serde_json::json!(env::var("TAIQ_CORS_ORIGINS").unwrap_or_default().split(',').map(str::trim).filter(|s| !s.is_empty()).collect::<Vec<_>>());
        serde_json::from_value(value).map_err(|e| e.to_string())?
    };
    if !cfg.upstream_url.starts_with("http://") || cfg.upstream_url.contains('@') || cfg.upstream_url.contains('?') || cfg.upstream_url.contains('#') || cfg.upstream_url[7..].contains('/') { return Err("Gateway upstream must be an HTTP origin".into()); }
    if cfg.token_hashes.iter().any(|h| h.len() != 64 || !h.chars().all(|c| c.is_ascii_hexdigit())) { return Err("Invalid token hash".into()); }
    let mut cfg = cfg;
    cfg.traces = tracing::load_override(cfg.traces)?;
    Ok(cfg)
}

fn authorized(headers: &HeaderMap, cfg: &Config) -> bool {
    let token = headers.get("authorization").and_then(|v| v.to_str().ok()).and_then(|v| v.strip_prefix("Bearer "))
        .or_else(|| headers.get("x-api-key").and_then(|v| v.to_str().ok()));
    let Some(token) = token else { return false; };
    let digest = hex::encode(Sha256::digest(token.as_bytes()));
    cfg.token_hashes.iter().any(|candidate| {
        if !bool::from(candidate.as_bytes().ct_eq(digest.as_bytes())) { return false; }
        cfg.token_expires.get(candidate).and_then(|v| v.as_deref()).map(|expiry| {
            DateTime::parse_from_rfc3339(expiry).map(|time| time.with_timezone(&Utc) > Utc::now()).unwrap_or(false)
        }).unwrap_or(true)
    })
}

#[derive(Clone)]
struct AppState { client: reqwest::Client }
fn error(status: StatusCode, message: &str) -> Response { (status, message.to_owned()).into_response() }
async fn live() -> impl IntoResponse { axum::Json(serde_json::json!({"status":"ok"})) }
async fn ready(State(state): State<Arc<AppState>>) -> Response {
    let Ok(cfg) = load_config() else { return error(StatusCode::SERVICE_UNAVAILABLE, "Gateway config unavailable"); };
    match state.client.get(format!("{}{}", cfg.upstream_url, cfg.upstream_health)).timeout(Duration::from_secs(2)).send().await {
        Ok(response) if response.status().is_success() => axum::Json(serde_json::json!({"status":"ready"})).into_response(),
        _ => error(StatusCode::SERVICE_UNAVAILABLE, "Engine is not ready"),
    }
}
async fn proxy(State(state): State<Arc<AppState>>, Path(path): Path<String>, method: Method, headers: HeaderMap, body: Bytes) -> Response {
    let Ok(cfg) = load_config() else { return error(StatusCode::SERVICE_UNAVAILABLE, "Gateway config unavailable"); };
    let mut trace = tracing::Capture::new(&cfg.traces, &method, &path, &headers, &cfg.endpoint_id, &body);
    if !authorized(&headers, &cfg) { trace.finish(401, HeaderMap::new(), Vec::new(), Some("Invalid endpoint token")); trace.send(state.client.clone()); return error(StatusCode::UNAUTHORIZED, "Invalid endpoint token"); }
    if !cfg.allowed_paths.contains(&path) || path.contains("..") { trace.finish(404, HeaderMap::new(), Vec::new(), Some("Inference route not found")); trace.send(state.client.clone()); return error(StatusCode::NOT_FOUND, "Inference route not found"); }
    if body.len() > 10_000_000 { trace.finish(413, HeaderMap::new(), Vec::new(), Some("Inference request exceeds 10 MB")); trace.send(state.client.clone()); return error(StatusCode::PAYLOAD_TOO_LARGE, "Inference request exceeds 10 MB"); }
    let mut request = state.client.request(method, format!("{}/{}", cfg.upstream_url, path)).body(body.to_vec()).timeout(Duration::from_secs(120));
    if let Some(content_type) = headers.get("content-type") { request = request.header("content-type", content_type); }
    if let Ok(native_key) = env::var("TAIQ_ENGINE_API_KEY") { request = request.bearer_auth(native_key); }
    else if env::var("TAIQ_FORWARD_CLIENT_TOKEN").as_deref() == Ok("true") {
        if let Some(token) = headers.get("authorization") { request = request.header("authorization", token); }
    }
    let response = match request.send().await { Ok(response) => response, Err(_) => { trace.finish(502, HeaderMap::new(), Vec::new(), Some("Engine request failed")); trace.send(state.client.clone()); return error(StatusCode::BAD_GATEWAY, "Engine request failed") } };
    let status = response.status();
    let response_headers = response.headers().clone();
    let content_type = response.headers().get("content-type").cloned();
    let client = state.client.clone();
    let stream = async_stream::stream! {
        let mut upstream = response.bytes_stream();
        let mut collected = Vec::new();
        let mut failed = false;
        while let Some(chunk) = upstream.next().await {
            match chunk {
                Ok(bytes) => { trace.first_byte(); collected.extend_from_slice(&bytes); yield Ok::<_, std::io::Error>(bytes); }
                Err(error) => { failed = true; yield Err(std::io::Error::other(error)); break; }
            }
        }
        trace.finish(status.as_u16(), response_headers, collected, failed.then_some("Upstream stream failed"));
        trace.send(client);
    };
    let mut out = Response::builder().status(status);
    if let Some(value) = content_type { out = out.header("content-type", value); }
    out.body(Body::from_stream(stream)).unwrap_or_else(|_| error(StatusCode::INTERNAL_SERVER_ERROR, "Response failed"))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cfg = load_config().map_err(std::io::Error::other)?;
    let mut cors = CorsLayer::new().allow_methods([Method::GET, Method::POST]).allow_headers(Any);
    if !cfg.cors_origins.is_empty() {
        let origins: Vec<HeaderValue> = cfg.cors_origins.iter().map(|v| v.parse()).collect::<Result<_, _>>()?;
        cors = cors.allow_origin(origins);
    }
    let client = reqwest::Client::builder().no_proxy().build()?;
    let state = Arc::new(AppState { client });
    let app = Router::new().route("/health/live", get(live)).route("/health/ready", get(ready))
        .route("/{*path}", axum::routing::any(proxy)).layer(cors).with_state(state);
    let port: u16 = env::var("TAIQ_GATEWAY_PORT").unwrap_or_else(|_| "8087".into()).parse()?;
    let grpc_port: u16 = env::var("TAIQ_GATEWAY_GRPC_PORT")
        .unwrap_or_else(|_| port.checked_add(1).unwrap_or(0).to_string()).parse()?;
    if grpc_port == 0 { return Err("No gRPC port available".into()); }
    if grpc_port == port { return Err("A separate gRPC port is required".into()); }
    let listener = tokio::net::TcpListener::bind(format!("0.0.0.0:{port}")).await?;
    tokio::try_join!(
        async { axum::serve(listener, app).await.map_err(|error| error.to_string()) },
        async { grpc_bridge::serve("0.0.0.0", grpc_port, port).await
            .map_err(|error| error.to_string()) }
    ).map_err(std::io::Error::other)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn token_expiration_and_revocation() {
        let token = "te_example";
        let digest = hex::encode(Sha256::digest(token.as_bytes()));
        let cfg = Config { endpoint_id: "endpoint".into(), upstream_url: "http://127.0.0.1:8000".into(),
            upstream_health: "/health".into(), token_hashes: vec![digest.clone()],
            token_expires: HashMap::new(), allowed_paths: default_paths(), cors_origins: vec![], traces: tracing::TraceConfig::default() };
        let mut headers = HeaderMap::new();
        headers.insert("authorization", "Bearer te_example".parse().unwrap());
        assert!(authorized(&headers, &cfg));
        let mut expired = cfg.clone();
        expired.token_expires.insert(digest, Some("2020-01-01T00:00:00+00:00".into()));
        assert!(!authorized(&headers, &expired));
        expired.token_hashes.clear();
        assert!(!authorized(&headers, &expired));
    }
}
