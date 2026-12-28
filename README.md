# TaIQ local gateway (Rust)

A small authentication and streaming gateway placed beside an inference engine.
It accepts the same endpoint token hashes and expiration values as the Python
gateway. Update `TAIQ_GATEWAY_CONFIG_FILE` atomically to revoke a token without
restarting the engine. Alternatively set `TAIQ_GATEWAY_CONFIG_JSON`, or use the
DataLab chart's `TAIQ_BOOTSTRAP_JSON` and `TAIQ_ENGINE_PORT` variables.

The engine should listen on loopback or a private Pod port. The gateway listens
on `TAIQ_GATEWAY_PORT` (default 8087), checks a bearer token or `x-api-key`,
allowlists inference paths, and streams the response. `TAIQ_ENGINE_API_KEY`
supplies a separate static engine key when the engine supports authentication.
For bundled TaIQ inference runtimes, `TAIQ_FORWARD_CLIENT_TOKEN=true` forwards
the already verified client token instead.

Build and test with `cargo test` and `cargo build --release`. Docker builds use
the committed Cargo lockfile.

The gateway also listens for gRPC on `TAIQ_GATEWAY_GRPC_PORT` (HTTP port + 1
by default). `taiq.transport.v1.Bridge` in `proto/bridge.proto` exposes the
same token and route checks through unary `Call` and server-streaming `Stream`.
