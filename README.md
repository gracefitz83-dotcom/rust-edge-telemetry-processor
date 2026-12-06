# Rust Edge Telemetry Processor

A high-concurrency edge ingestion service built in **Rust** (**Axum** + **Tokio** + **AWS SDK for Rust**) that accepts live security telemetry over HTTP and streams events into **Amazon Kinesis Data Streams**.

## Architecture

    Edge Security Sensors (WAF / IDS / Firewalls)
       |  HTTP POST /telemetry or /telemetry/batch
       v
    Rust Axum + Tokio Daemon (src/main.rs, Port 8080)
       |  PutRecord / PutRecords (PartitionKey = sensor_id)
       v
    Amazon Kinesis Data Stream (Multi-Shard Streaming)
       |
       +---> Shard 0 (e.g., fw-edge-01, waf-edge-02)
       +---> Shard 1 (e.g., ids-edge-03)

## Key Engineering Decisions
- **Non-Blocking Concurrency (Axum + Tokio):** Handles high-volume concurrent sensor connections without thread-per-connection overhead, returning `202 Accepted` once records land in Kinesis.
- **Per-Sensor Ordering (`PartitionKey`):** Routes all telemetry by `sensor_id`, guaranteeing chronological ordering per edge device while scaling horizontally across Kinesis shards.
- **Batch Ingestion (`PutRecords`):** Exposes `/telemetry/batch` to ship bursts of alerts in a single AWS API call.
- **Lock-Free Metrics (`AtomicU64`):** Tracks `events_forwarded` across async worker tasks without mutex contention.
- **Multi-Stage Container (`Dockerfile`):** Compiles in `rust:slim` and ships only the release binary inside `debian:bookworm-slim` for minimal attack surface.

## Endpoints

| Method | Endpoint | Description |
| --- | --- | --- |
| `GET` | `/health` | Returns stream name and lock-free `events_forwarded` counter |
| `POST` | `/telemetry` | Streams a single JSON security event via Kinesis `PutRecord` |
| `POST` | `/telemetry/batch` | Streams a JSON array of events via Kinesis `PutRecords` |

## Run Locally (Podman + Moto AWS Simulator)

    podman run -d --name moto-kinesis -p 127.0.0.1:5000:5000 docker.io/motoserver/moto:latest
    # Create 2-shard stream 'edge-telemetry-stream' in Moto, then start Rust server:
    AWS_REGION=us-east-1 AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test AWS_ENDPOINT_URL=http://127.0.0.1:5000 cargo run

Test single & batch ingestion:

    curl -i -X POST http://127.0.0.1:8080/telemetry -H "Content-Type: application/json" -d '{"sensor_id":"fw-edge-01","event_type":"ssh_bruteforce","severity":"high","source_ip":"203.0.113.42","message":"Failed password for root x12"}'
