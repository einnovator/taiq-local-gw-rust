FROM rust:bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY build.rs ./
COPY proto ./proto
COPY src ./src
RUN cargo build --release --locked

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/* && useradd --system --uid 10001 gateway
COPY --from=build /src/target/release/taiq-local-gw-rust /usr/local/bin/taiq-local-gw-rust
USER 10001
EXPOSE 8087 8088
ENTRYPOINT ["/usr/local/bin/taiq-local-gw-rust"]
