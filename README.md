# TaIQ local gateway (Rust)

This gateway sits beside a private inference service. It verifies endpoint tokens locally, allows configured routes, and streams responses from the upstream. DataLab can provision it, but an already configured gateway continues serving when DataLab is unavailable. It is an allowlist proxy, not a general HTTP proxy.

## Endpoint and protocol scope

| API family | Default paths |
| --- | --- |
| OpenAI compatible | `/v1/chat/completions`, `/v1/completions`, `/v1/embeddings`, `/v1/models` |
| Messages | `/v1/messages` |
| Ollama compatible | `/api/generate`, `/api/chat`, `/api/embed`, `/api/tags` |
| TaIQ prediction | `/endpoints/{endpoint_id}/infer` with legacy bootstrap, or when listed explicitly |

`allowed_paths` contains exact relative paths, without a leading slash. Add other prediction or custom paths there. The gateway forwards the request body and content type. It forwards a native engine key or the verified client bearer token if configured; other client headers are not passed upstream. The response exposes upstream status, content type, and streamed body. Request bodies above 10 MB are rejected. Query parameters are currently not forwarded to the upstream.

The public HTTP listener supports **methods routed to the configured path**. The optional gRPC listener implements `taiq.transport.v1.Bridge` in [proto/bridge.proto](proto/bridge.proto). `Call` is unary and `Stream` returns response chunks. An `Envelope.json` request contains JSON bytes with `method`, `path`, `headers`, and `body_base64`; a reply contains `status`, `headers`, and `body_base64`. Bridge calls loop through the local HTTP listener and receive the same token and route checks. It is a gRPC transport bridge, not a native model-specific gRPC API. The bridge accepts GET, POST, PUT, PATCH, and DELETE.

## Configuration

Set `TAIQ_GATEWAY_CONFIG_FILE` to an absolute path to YAML (`.yaml` or `.yml`) or JSON. [config/config.yaml](config/config.yaml) is a starting example. The Rust gateway reads the config for each request. Replace it atomically when rotating tokens. Without a file variable, `TAIQ_GATEWAY_CONFIG_JSON` is used. If neither is set, `config/config.yaml` in the working directory is used unless legacy bootstrap configuration is present. `TAIQ_BOOTSTRAP_JSON` and `TAIQ_ENGINE_PORT` remain supported.

| Setting | Meaning |
| --- | --- |
| `endpoint_id` | Endpoint identifier attached to spans |
| `upstream_url` | Private `http://` origin without a path |
| `upstream_health` | Upstream readiness path; default `/health` |
| `token_hashes` | Accepted SHA-256 token digests |
| `token_expires` | Optional digest to expiry timestamp map |
| `allowed_paths` | Exact relative route allowlist |
| `cors_origins` | Optional browser origins |
| `traces` | OTLP export options below |

Clients authenticate with `Authorization: Bearer TOKEN` or `x-api-key: TOKEN`. `TAIQ_ENGINE_API_KEY` replaces client credentials with an upstream key. `TAIQ_FORWARD_CLIENT_TOKEN=true` instead forwards the verified bearer token. Keep the upstream on loopback or a private Pod network and expose the gateway through TLS.

Replace the example's empty `token_hashes` list with the SHA-256 digest of a real token before starting it; an empty list authorizes no clients. Keep the plaintext token outside the configuration file.

`TAIQ_GATEWAY_PORT` defaults to 8087 and `TAIQ_GATEWAY_GRPC_PORT` defaults to HTTP port plus one. The Docker image exposes 8087 and 8088. Mount the config file in a container and set `TAIQ_GATEWAY_CONFIG_FILE` to its mounted path; the Docker image does not copy `config/`.

## OTLP integration

Tracing is opt-in. The `traces.destinations` list can send each completed request to multiple OTLP/HTTP JSON receivers. Each destination has a `name`, a complete ingestion `endpoint`, and optional authentication `headers`:

```yaml
traces:
  max_body_bytes: 10000000
  include_sensitive: false
  destinations:
    - name: tempo
      endpoint: http://tempo:4318/v1/traces
    - name: second-receiver
      endpoint: https://receiver.example/v1/traces
      headers:
        Authorization: Bearer REPLACE_ME
```

`TAIQ_GATEWAY_TRACES_FILE` overrides just the `traces` object with YAML or JSON. `TAIQ_GATEWAY_TRACES_JSON` takes precedence over that file and the main config. An empty destination list disables export. Use an endpoint reachable **from the gateway process**; `localhost` inside a container means that container.

Each span records trace and span IDs, timestamps, HTTP method and path, status, endpoint ID, transport, errors, request and response headers, base64 bodies, original byte counts, and truncation flags. The current Rust span does not include URL query parameters. `max_body_bytes` defaults to 10 MB per exported body. The current implementation buffers streaming response chunks in memory while tracing. Authorization, API key, and cookie headers are redacted unless `include_sensitive: true`; bodies can contain secrets regardless of that flag.

Export runs asynchronously after the response stream completes. An export failure does not fail inference. Export uses OTLP/**HTTP JSON**, not OTLP/gRPC. The gRPC Bridge is an ingress protocol, and its calls are traced through the HTTP handler. See [sbin/README.md](sbin/README.md) for local receivers and Helm notes.

When present in JSON or streaming usage responses, the span also records request and response model IDs and input/output token counts. It records total gateway duration, first response byte latency, and whether the HTTP status was 429. First response byte is not necessarily the first generated token; token counts are absent when the engine does not report usage.

Compared with [Amazon Bedrock runtime metrics](https://docs.aws.amazon.com/bedrock/latest/userguide/monitoring-runtime-metrics.html), gateway spans support request volume, end-to-end latency, HTTP client/server errors, 429 throttles, and reported input/output tokens. The gateway counts rejected requests too. Image counts, prompt-cache token counts, quota usage, true time to first generated token, and log-delivery metrics require engine or collector data.
