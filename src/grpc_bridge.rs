//! gRPC transport for the existing runtime HTTP API.

use base64::{Engine as _, engine::general_purpose::STANDARD};
use futures_util::{Stream, StreamExt, stream};
use serde::Deserialize;
use serde_json::json;
use std::{collections::HashMap, net::SocketAddr, pin::Pin};
use tonic::{Request, Response, Status};

pub mod wire {
    tonic::include_proto!("taiq.transport.v1");
}
use wire::{Envelope, bridge_server::{Bridge, BridgeServer}};

const MAX_BODY: usize = 100 * 1024 * 1024;
const MAX_MESSAGE: usize = MAX_BODY * 2 + 4096;

#[derive(Deserialize)]
struct BridgeRequest {
    method: String,
    path: String,
    #[serde(default)]
    headers: HashMap<String, String>,
    #[serde(default)]
    body_base64: String,
}

fn decode(message: Envelope) -> Result<(reqwest::Method, String, reqwest::header::HeaderMap, Vec<u8>), Status> {
    let request: BridgeRequest = serde_json::from_slice(&message.json)
        .map_err(|error| Status::invalid_argument(error.to_string()))?;
    let method = match request.method.to_ascii_uppercase().as_str() {
        "GET" => reqwest::Method::GET,
        "POST" => reqwest::Method::POST,
        "PUT" => reqwest::Method::PUT,
        "PATCH" => reqwest::Method::PATCH,
        "DELETE" => reqwest::Method::DELETE,
        _ => return Err(Status::invalid_argument("Unsupported method")),
    };
    if !request.path.starts_with('/') || request.path.starts_with("//")
        || request.path.split('/').any(|part| part == "..")
        || request.path.contains('#')
    {
        return Err(Status::invalid_argument("Invalid request path"));
    }
    let mut headers = reqwest::header::HeaderMap::new();
    for (name, value) in request.headers {
        if name.eq_ignore_ascii_case("host") || name.eq_ignore_ascii_case("content-length") {
            continue;
        }
        let name = reqwest::header::HeaderName::from_bytes(name.as_bytes())
            .map_err(|_| Status::invalid_argument("Invalid header name"))?;
        let value = reqwest::header::HeaderValue::from_str(&value)
            .map_err(|_| Status::invalid_argument("Invalid header value"))?;
        headers.insert(name, value);
    }
    headers.insert("x-taiq-transport", reqwest::header::HeaderValue::from_static("grpc"));
    let body = STANDARD.decode(request.body_base64)
        .map_err(|_| Status::invalid_argument("Invalid request body"))?;
    if body.len() > MAX_BODY { return Err(Status::resource_exhausted("Request exceeds 100 MiB")); }
    Ok((method, request.path, headers, body))
}

fn reply(status: u16, body: &[u8], content_type: &str) -> Envelope {
    Envelope { json: serde_json::to_vec(&json!({"status": status,
        "headers": {"content-type": content_type}, "body_base64": STANDARD.encode(body)}))
        .expect("reply serialization") }
}

#[derive(Clone)]
struct BridgeHandler {
    origin: String,
    client: reqwest::Client,
}

#[tonic::async_trait]
impl Bridge for BridgeHandler {
    async fn call(&self, request: Request<Envelope>) -> Result<Response<Envelope>, Status> {
        let (method, path, headers, body) = decode(request.into_inner())?;
        let response = self.client.request(method, format!("{}{}", self.origin, path))
            .headers(headers).body(body).send().await
            .map_err(|error| Status::unavailable(error.to_string()))?;
        let status = response.status().as_u16();
        let content_type = response.headers().get("content-type")
            .and_then(|value| value.to_str().ok()).unwrap_or("application/octet-stream").to_owned();
        let body = response.bytes().await.map_err(|error| Status::unavailable(error.to_string()))?;
        if body.len() > MAX_BODY { return Err(Status::resource_exhausted("Response exceeds 100 MiB")); }
        Ok(Response::new(reply(status, &body, &content_type)))
    }

    type StreamStream = Pin<Box<dyn Stream<Item = Result<Envelope, Status>> + Send + 'static>>;

    async fn stream(&self, request: Request<Envelope>) -> Result<Response<Self::StreamStream>, Status> {
        let (method, path, headers, body) = decode(request.into_inner())?;
        let response = self.client.request(method, format!("{}{}", self.origin, path))
            .headers(headers).body(body).send().await
            .map_err(|error| Status::unavailable(error.to_string()))?;
        let status = response.status().as_u16();
        let content_type = response.headers().get("content-type")
            .and_then(|value| value.to_str().ok()).unwrap_or("application/octet-stream").to_owned();
        let first = reply(status, &[], &content_type);
        let chunks = response.bytes_stream().map(move |chunk| {
            chunk.map(|bytes| reply(status, &bytes, &content_type))
                .map_err(|error| Status::unavailable(error.to_string()))
        });
        Ok(Response::new(Box::pin(stream::once(async move { Ok(first) }).chain(chunks))))
    }
}

pub async fn serve(host: &str, port: u16, http_port: u16) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let address: SocketAddr = format!("{host}:{port}").parse()?;
    let handler = BridgeHandler { origin: format!("http://127.0.0.1:{http_port}"),
        client: reqwest::Client::builder().no_proxy().build()? };
    tonic::transport::Server::builder().add_service(BridgeServer::new(handler)
        .max_decoding_message_size(MAX_MESSAGE).max_encoding_message_size(MAX_MESSAGE))
        .serve(address).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bridge_rejects_unsafe_paths_and_oversized_bodies() {
        for path in ["http://other/health", "//other/health", "/../secret"] {
            let request = Envelope { json: json!({"method":"GET", "path":path}).to_string().into_bytes() };
            assert!(decode(request).is_err());
        }
    }

    #[tokio::test]
    async fn bridge_forwards_authenticated_call_and_stream() {
        use axum::{Router, routing::get, http::HeaderMap};
        use wire::bridge_client::BridgeClient;

        async fn handler(headers: HeaderMap) -> (axum::http::StatusCode, &'static str) {
            if headers.get("authorization").and_then(|value| value.to_str().ok()) == Some("Bearer valid") {
                (axum::http::StatusCode::OK, "ready")
            } else {
                (axum::http::StatusCode::UNAUTHORIZED, "denied")
            }
        }
        let http = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http_port = http.local_addr().unwrap().port();
        let grpc = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let grpc_port = grpc.local_addr().unwrap().port();
        drop(grpc);
        let http_task = tokio::spawn(async move {
            axum::serve(http, Router::new().route("/health", get(handler))).await.unwrap();
        });
        let grpc_task = tokio::spawn(async move {
            serve("127.0.0.1", grpc_port, http_port).await.unwrap();
        });
        let result = async {
            let mut client = loop {
                if let Ok(client) = BridgeClient::connect(format!("http://127.0.0.1:{grpc_port}")).await {
                    break client;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            };
            let request = Envelope { json: json!({"method":"GET", "path":"/health",
                "headers":{"authorization":"Bearer valid"}}).to_string().into_bytes() };
            let reply = client.call(request.clone()).await.unwrap().into_inner();
            let value: serde_json::Value = serde_json::from_slice(&reply.json).unwrap();
            assert_eq!(value["status"], 200);
            assert_eq!(STANDARD.decode(value["body_base64"].as_str().unwrap()).unwrap(), b"ready");
            let mut stream = client.stream(request).await.unwrap().into_inner();
            let mut chunks = Vec::new();
            while let Some(item) = stream.message().await.unwrap() {
                let part: serde_json::Value = serde_json::from_slice(&item.json).unwrap();
                chunks.extend(STANDARD.decode(part["body_base64"].as_str().unwrap()).unwrap());
            }
            assert_eq!(chunks, b"ready");
            let denied = client.call(Envelope { json: json!({"method":"GET", "path":"/health"})
                .to_string().into_bytes() }).await.unwrap().into_inner();
            assert_eq!(serde_json::from_slice::<serde_json::Value>(&denied.json).unwrap()["status"], 401);
        };
        tokio::time::timeout(std::time::Duration::from_secs(5), result).await.unwrap();
        grpc_task.abort();
        http_task.abort();
    }
}
