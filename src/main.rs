use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};

use aws_config::BehaviorVersion;
use aws_sdk_kinesis::{
    primitives::Blob,
    types::PutRecordsRequestEntry,
    Client as KinesisClient,
};
use axum::{
    extract::State,
    http::StatusCode,
    routing::{get, post},
    Json, Router,
};
use serde::{Deserialize, Serialize};

#[derive(Clone)]
struct AppState {
    kinesis: KinesisClient,
    stream_name: String,
    events_forwarded: Arc<AtomicU64>,
}

#[derive(Debug, Deserialize, Serialize)]
struct TelemetryEvent {
    sensor_id: String,
    event_type: String,
    severity: String,
    source_ip: String,
    message: String,
}

#[derive(Serialize)]
struct HealthResponse {
    status: &'static str,
    stream_name: String,
    events_forwarded: u64,
}

#[derive(Serialize)]
struct IngestResponse {
    status: &'static str,
    shard_id: String,
    sequence_number: String,
}

#[derive(Serialize)]
struct BatchResponse {
    status: &'static str,
    accepted_count: usize,
    failed_count: i32,
}

async fn health(State(state): State<AppState>) -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "ok",
        stream_name: state.stream_name,
        events_forwarded: state.events_forwarded.load(Ordering::Relaxed),
    })
}

async fn ingest_event(
    State(state): State<AppState>,
    Json(event): Json<TelemetryEvent>,
) -> Result<(StatusCode, Json<IngestResponse>), (StatusCode, String)> {
    let payload = serde_json::to_vec(&event)
        .map_err(|e| (StatusCode::BAD_REQUEST, format!("Invalid JSON: {e}")))?;

    let output = state
        .kinesis
        .put_record()
        .stream_name(&state.stream_name)
        .partition_key(&event.sensor_id)
        .data(Blob::new(payload))
        .send()
        .await
        .map_err(|e| (StatusCode::BAD_GATEWAY, format!("Kinesis error: {e}")))?;

    state.events_forwarded.fetch_add(1, Ordering::Relaxed);

    Ok((
        StatusCode::ACCEPTED,
        Json(IngestResponse {
            status: "queued",
            shard_id: output.shard_id().to_string(),
            sequence_number: output.sequence_number().to_string(),
        }),
    ))
}

async fn ingest_batch(
    State(state): State<AppState>,
    Json(events): Json<Vec<TelemetryEvent>>,
) -> Result<(StatusCode, Json<BatchResponse>), (StatusCode, String)> {
    if events.is_empty() {
        return Err((StatusCode::BAD_REQUEST, "Batch cannot be empty".into()));
    }

    let mut entries = Vec::with_capacity(events.len());
    for event in &events {
        let payload = serde_json::to_vec(event)
            .map_err(|e| (StatusCode::BAD_REQUEST, format!("Serialization error: {e}")))?;

        let entry = PutRecordsRequestEntry::builder()
            .partition_key(&event.sensor_id)
            .data(Blob::new(payload))
            .build()
            .map_err(|e| (StatusCode::BAD_REQUEST, format!("Invalid record: {e}")))?;

        entries.push(entry);
    }

    let total = entries.len();
    let output = state
        .kinesis
        .put_records()
        .stream_name(&state.stream_name)
        .set_records(Some(entries))
        .send()
        .await
        .map_err(|e| (StatusCode::BAD_GATEWAY, format!("Kinesis batch error: {e}")))?;

    let failed = output.failed_record_count().unwrap_or(0);
    let succeeded = total.saturating_sub(failed as usize) as u64;
    state.events_forwarded.fetch_add(succeeded, Ordering::Relaxed);

    Ok((
        StatusCode::ACCEPTED,
        Json(BatchResponse {
            status: "queued",
            accepted_count: succeeded as usize,
            failed_count: failed,
        }),
    ))
}

#[tokio::main]
async fn main() {
    let stream_name =
        std::env::var("KINESIS_STREAM_NAME").unwrap_or_else(|_| "edge-telemetry-stream".into());
    let bind_addr = std::env::var("BIND_ADDR").unwrap_or_else(|_| "127.0.0.1:8080".into());

    let mut loader = aws_config::defaults(BehaviorVersion::latest());
    if let Ok(endpoint) = std::env::var("AWS_ENDPOINT_URL") {
        loader = loader.endpoint_url(endpoint);
    }
    let sdk_config = loader.load().await;
    let kinesis = KinesisClient::new(&sdk_config);

    let state = AppState {
        kinesis,
        stream_name: stream_name.clone(),
        events_forwarded: Arc::new(AtomicU64::new(0)),
    };

    let app = Router::new()
        .route("/health", get(health))
        .route("/telemetry", post(ingest_event))
        .route("/telemetry/batch", post(ingest_batch))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(&bind_addr)
        .await
        .expect("Failed to bind TCP listener");

    println!("[RUST-EDGE] Listening on http://{bind_addr} -> Kinesis stream '{stream_name}'");
    axum::serve(listener, app).await.expect("Server crashed");
}
