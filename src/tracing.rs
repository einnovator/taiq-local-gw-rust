use axum::http::{HeaderMap, Method};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{env, fs, time::{SystemTime, UNIX_EPOCH}};
use uuid::Uuid;

#[derive(Clone, Default, Deserialize)]
pub struct TraceConfig {
    #[serde(default)] pub destinations: Vec<Destination>,
    #[serde(default)] pub include_sensitive: bool,
    pub max_body_bytes: Option<usize>,
}
#[derive(Clone, Deserialize)]
pub struct Destination {
    pub name: String,
    pub endpoint: String,
    #[serde(default)] pub headers: std::collections::HashMap<String, String>,
}
pub fn load_override(mut cfg: TraceConfig) -> Result<TraceConfig, String> {
    if let Ok(path) = env::var("TAIQ_GATEWAY_TRACES_FILE") {
        let contents = fs::read(&path).map_err(|e| e.to_string())?;
        cfg = if path.ends_with(".yaml") || path.ends_with(".yml") {
            serde_yaml::from_slice(&contents).map_err(|e| e.to_string())?
        } else { serde_json::from_slice(&contents).map_err(|e| e.to_string())? };
    }
    if let Ok(value) = env::var("TAIQ_GATEWAY_TRACES_JSON") {
        cfg = serde_json::from_str(&value).map_err(|e| e.to_string())?;
    }
    for dest in &cfg.destinations {
        if dest.name.is_empty() || !(dest.endpoint.starts_with("http://") || dest.endpoint.starts_with("https://")) {
            return Err("Trace destination needs name and OTLP HTTP endpoint".into());
        }
    }
    Ok(cfg)
}
fn now() -> u128 { SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos() }
fn headers(map: &HeaderMap, sensitive: bool) -> Value {
    let mut result = serde_json::Map::new();
    for (name, value) in map {
        let name = name.as_str();
        let private = ["authorization", "x-api-key", "cookie", "set-cookie", "proxy-authorization"].contains(&name);
        result.insert(name.into(), json!(if private && !sensitive { "[REDACTED]" } else { value.to_str().unwrap_or("[BINARY]") }));
    }
    Value::Object(result)
}
fn attr(key: &str, value: impl ToString) -> Value { json!({"key":key,"value":{"stringValue":value.to_string()}}) }
pub struct Capture {
    cfg: TraceConfig, method: String, path: String, endpoint_id: String,
    request_headers: HeaderMap, request_body: Vec<u8>, response_headers: HeaderMap,
    response_body: Vec<u8>, status: u16, error: String, start: u128, end: u128,
    trace_id: String, span_id: String,
    first_byte: Option<u128>,
}
impl Capture {
    pub fn new(cfg: &TraceConfig, method: &Method, path: &str, headers: &HeaderMap, endpoint_id: &str, body: &[u8]) -> Self {
        Self { cfg: cfg.clone(), method: method.to_string(), path: format!("/{path}"), endpoint_id: endpoint_id.into(),
            request_headers: headers.clone(), request_body: body.to_vec(), response_headers: HeaderMap::new(), response_body: Vec::new(),
            status: 0, error: String::new(), start: now(), end: 0,
            trace_id: Uuid::new_v4().simple().to_string(), span_id: Uuid::new_v4().simple().to_string()[..16].into(), first_byte: None }
    }
    pub fn first_byte(&mut self) { if self.first_byte.is_none() { self.first_byte = Some(now()); } }
    pub fn finish(&mut self, status: u16, headers: HeaderMap, body: Vec<u8>, error: Option<&str>) {
        self.status = status; self.response_headers = headers; self.response_body = body;
        self.error = error.unwrap_or_default().into(); self.end = now();
    }
    pub fn send(self, client: reqwest::Client) {
        if self.cfg.destinations.is_empty() { return; }
        tokio::spawn(async move {
            let max = self.cfg.max_body_bytes.unwrap_or(10_000_000);
            let mut fields = vec![
                attr("http.request.method", &self.method), attr("url.path", &self.path),
                attr("http.response.status_code", self.status), attr("taiq.endpoint_id", &self.endpoint_id),
                attr("http.request.headers", headers(&self.request_headers, self.cfg.include_sensitive)),
                attr("http.response.headers", headers(&self.response_headers, self.cfg.include_sensitive)),
                attr("error.message", &self.error), attr("taiq.transport", if self.request_headers.get("x-taiq-transport").and_then(|v| v.to_str().ok()) == Some("grpc") { "grpc" } else { "http" }),
            ];
            for (prefix, body) in [("http.request", &self.request_body), ("http.response", &self.response_body)] {
                fields.push(attr(&format!("{prefix}.body_base64"), STANDARD.encode(&body[..body.len().min(max)])));
                fields.push(attr(&format!("{prefix}.body_bytes"), body.len()));
                fields.push(attr(&format!("{prefix}.body_truncated"), body.len() > max));
            }
            fields.push(attr("taiq.invocation.duration_ms", (self.end - self.start) as f64 / 1_000_000.0));
            if let Some(first) = self.first_byte { fields.push(attr("taiq.invocation.time_to_first_byte_ms", (first - self.start) as f64 / 1_000_000.0)); }
            let parse = |body: &[u8]| -> Value {
                serde_json::from_slice(body).unwrap_or_else(|_| {
                    std::str::from_utf8(body).unwrap_or("").lines().rev()
                        .filter_map(|line| line.strip_prefix("data: "))
                        .find_map(|line| serde_json::from_str(line).ok()).unwrap_or(Value::Null)
                })
            };
            let request = parse(&self.request_body);
            let response = parse(&self.response_body);
            if let Some(model) = request.get("model").and_then(Value::as_str) { fields.push(attr("gen_ai.request.model", model)); }
            if let Some(model) = response.get("model").and_then(Value::as_str) { fields.push(attr("gen_ai.response.model", model)); }
            fields.push(attr("taiq.invocation.throttled", self.status == 429));
            let usage = response.get("usage").unwrap_or(&response);
            for (key, names) in [("gen_ai.usage.input_tokens", ["prompt_tokens", "input_tokens", "prompt_eval_count"]),
                                 ("gen_ai.usage.output_tokens", ["completion_tokens", "output_tokens", "eval_count"])] {
                if let Some(count) = names.iter().find_map(|name| usage.get(*name).and_then(Value::as_u64)) {
                    fields.push(attr(key, count));
                }
            }
            let payload = json!({"resourceSpans":[{"resource":{"attributes":[attr("service.name", "taiq-local-gw-rust")]},
                "scopeSpans":[{"scope":{"name":"taiq.local.gateway"},"spans":[{
                    "traceId":self.trace_id,"spanId":self.span_id,"name":format!("{} {}", self.method,self.path),
                    "kind":2,"startTimeUnixNano":self.start.to_string(),"endTimeUnixNano":self.end.to_string(),
                    "attributes":fields,"status":{"code":if self.status >= 500 || !self.error.is_empty() {2} else {1}}
                }]}]}]});
            for dest in self.cfg.destinations {
                let mut request = client.post(&dest.endpoint).timeout(std::time::Duration::from_secs(5)).json(&payload);
                for (key, value) in dest.headers { request = request.header(key, value); }
                let _ = request.send().await;
            }
        });
    }
}
