# Stage 1: Build the fast Rust release binary
FROM rust:slim AS builder
RUN apt-get update && apt-get install -y cmake build-essential && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY Cargo.toml ./
COPY src ./src
RUN cargo build --release

# Stage 2: Copy ONLY the compiled program into a tiny runtime container
FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y ca-certificates && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=builder /app/target/release/edge-telemetry-processor /usr/local/bin/edge-telemetry-processor
ENV BIND_ADDR=0.0.0.0:8080
EXPOSE 8080
CMD ["edge-telemetry-processor"]
