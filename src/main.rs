use axum::{
    extract::{Path, State},
    http::StatusCode,
    response::{
        sse::{Event, KeepAlive},
        Html, IntoResponse, Sse,
    },
    routing::{get, post},
    Json, Router,
};
use aws_credential_types::Credentials;
use aws_sdk_s3::{config::Region, Client as S3Client};
use chrono::{DateTime, Utc};
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use std::{convert::Infallible, sync::Arc};
use tokio::sync::broadcast;
use tokio_stream::{wrappers::BroadcastStream, StreamExt};
use uuid::Uuid;

static INDEX_HTML: &str = include_str!("../static/index.html");

// ─── Models ──────────────────────────────────────────────────────────────────

#[derive(Clone, Debug, Deserialize)]
struct StorageConfig {
    url: String,
    bucket: String,
    region: Option<String>,
    access_key: String,
    secret_key: String,
}

#[derive(Clone, Debug, Deserialize)]
struct MigrateRequest {
    source: StorageConfig,
    destination: StorageConfig,
}

#[derive(Clone, Debug, Serialize)]
struct ProgressEvent {
    current: u64,
    total: u64,
    current_file: String,
    status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

#[derive(Debug, Serialize, sqlx::FromRow)]
struct MigrationRecord {
    id: String,
    created_at: DateTime<Utc>,
    finished_at: Option<DateTime<Utc>>,
    source_url: String,
    source_bucket: String,
    source_region: Option<String>,
    source_access_key: String,
    dest_url: String,
    dest_bucket: String,
    dest_region: Option<String>,
    dest_access_key: String,
    total_objects: i64,
    migrated_objects: i64,
    error_count: i64,
    status: String,
}

// ─── App State ───────────────────────────────────────────────────────────────

struct AppState {
    channels: DashMap<String, broadcast::Sender<ProgressEvent>>,
    db: PgPool,
}

// ─── DB Helpers ──────────────────────────────────────────────────────────────

async fn setup_db(pool: &PgPool) -> Result<(), sqlx::Error> {
    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS migration_history (
            id                TEXT        PRIMARY KEY,
            created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            finished_at       TIMESTAMPTZ,
            source_url        TEXT        NOT NULL,
            source_bucket     TEXT        NOT NULL,
            source_region     TEXT,
            source_access_key TEXT        NOT NULL,
            dest_url          TEXT        NOT NULL,
            dest_bucket       TEXT        NOT NULL,
            dest_region       TEXT,
            dest_access_key   TEXT        NOT NULL,
            total_objects     BIGINT      NOT NULL DEFAULT 0,
            migrated_objects  BIGINT      NOT NULL DEFAULT 0,
            error_count       BIGINT      NOT NULL DEFAULT 0,
            status            TEXT        NOT NULL DEFAULT 'running'
        )
        "#,
    )
    .execute(pool)
    .await?;
    Ok(())
}

async fn db_insert(pool: &PgPool, id: &str, req: &MigrateRequest) -> Result<(), sqlx::Error> {
    sqlx::query(
        r#"INSERT INTO migration_history
           (id, source_url, source_bucket, source_region, source_access_key,
            dest_url, dest_bucket, dest_region, dest_access_key)
           VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)"#,
    )
    .bind(id)
    .bind(&req.source.url)
    .bind(&req.source.bucket)
    .bind(req.source.region.as_deref())
    .bind(&req.source.access_key)
    .bind(&req.destination.url)
    .bind(&req.destination.bucket)
    .bind(req.destination.region.as_deref())
    .bind(&req.destination.access_key)
    .execute(pool)
    .await?;
    Ok(())
}

async fn db_set_total(pool: &PgPool, id: &str, total: i64) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE migration_history SET total_objects=$1 WHERE id=$2")
        .bind(total)
        .bind(id)
        .execute(pool)
        .await?;
    Ok(())
}

async fn db_update_progress(
    pool: &PgPool,
    id: &str,
    migrated: i64,
    errors: i64,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE migration_history SET migrated_objects=$1, error_count=$2 WHERE id=$3",
    )
    .bind(migrated)
    .bind(errors)
    .bind(id)
    .execute(pool)
    .await?;
    Ok(())
}

async fn db_finish(
    pool: &PgPool,
    id: &str,
    status: &str,
    migrated: i64,
    total: i64,
    errors: i64,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        r#"UPDATE migration_history
           SET status=$1, migrated_objects=$2, total_objects=$3,
               error_count=$4, finished_at=NOW()
           WHERE id=$5"#,
    )
    .bind(status)
    .bind(migrated)
    .bind(total)
    .bind(errors)
    .bind(id)
    .execute(pool)
    .await?;
    Ok(())
}

const HISTORY_SELECT: &str = r#"
    SELECT id, created_at, finished_at,
           source_url, source_bucket, source_region, source_access_key,
           dest_url, dest_bucket, dest_region, dest_access_key,
           total_objects, migrated_objects, error_count, status
    FROM migration_history
"#;

// ─── S3 Client ───────────────────────────────────────────────────────────────

fn build_s3_client(cfg: &StorageConfig) -> S3Client {
    let creds = Credentials::from_keys(&cfg.access_key, &cfg.secret_key, None);
    let region = Region::new(
        cfg.region
            .clone()
            .unwrap_or_else(|| "us-east-1".to_string()),
    );
    let s3_cfg = aws_sdk_s3::Config::builder()
        .endpoint_url(&cfg.url)
        .credentials_provider(creds)
        .region(region)
        .force_path_style(true)
        .behavior_version_latest()
        .build();
    S3Client::from_conf(s3_cfg)
}

// ─── Handlers ────────────────────────────────────────────────────────────────

async fn index() -> Html<&'static str> {
    Html(INDEX_HTML)
}

async fn start_migration(
    State(state): State<Arc<AppState>>,
    Json(req): Json<MigrateRequest>,
) -> impl IntoResponse {
    let id = Uuid::new_v4().to_string();
    let (tx, _) = broadcast::channel::<ProgressEvent>(2048);
    state.channels.insert(id.clone(), tx.clone());

    if let Err(e) = db_insert(&state.db, &id, &req).await {
        tracing::warn!("DB insert failed: {e}");
    }

    tokio::spawn(run_migration(req, id.clone(), tx, state.db.clone()));

    Json(serde_json::json!({ "id": id }))
}

async fn migration_progress(
    Path(id): Path<String>,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    match state.channels.get(&id) {
        Some(tx) => {
            let rx = tx.subscribe();
            let stream = BroadcastStream::new(rx).filter_map(|result| {
                result.ok().map(|ev| {
                    let data = serde_json::to_string(&ev).unwrap_or_default();
                    Ok::<Event, Infallible>(Event::default().data(data))
                })
            });
            Sse::new(stream)
                .keep_alive(KeepAlive::default())
                .into_response()
        }
        None => (StatusCode::NOT_FOUND, "Migration not found").into_response(),
    }
}

async fn get_history(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let sql = format!("{HISTORY_SELECT} ORDER BY created_at DESC LIMIT 100");
    match sqlx::query_as::<_, MigrationRecord>(&sql)
        .fetch_all(&state.db)
        .await
    {
        Ok(records) => Json(records).into_response(),
        Err(e) => {
            tracing::error!("DB history query failed: {e}");
            (StatusCode::INTERNAL_SERVER_ERROR, "Failed to fetch history").into_response()
        }
    }
}

async fn get_migration_detail(
    Path(id): Path<String>,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    let sql = format!("{HISTORY_SELECT} WHERE id=$1");
    match sqlx::query_as::<_, MigrationRecord>(&sql)
        .bind(&id)
        .fetch_optional(&state.db)
        .await
    {
        Ok(Some(r)) => Json(r).into_response(),
        Ok(None) => (StatusCode::NOT_FOUND, "Migration not found").into_response(),
        Err(e) => {
            tracing::error!("DB detail query failed: {e}");
            (StatusCode::INTERNAL_SERVER_ERROR, "Failed to fetch migration").into_response()
        }
    }
}

// ─── Migration Task ───────────────────────────────────────────────────────────

async fn run_migration(
    req: MigrateRequest,
    id: String,
    tx: broadcast::Sender<ProgressEvent>,
    db: PgPool,
) {
    let src = build_s3_client(&req.source);
    let dst = build_s3_client(&req.destination);

    // Collect all keys with pagination
    let mut keys: Vec<String> = Vec::new();
    let mut continuation: Option<String> = None;

    loop {
        let mut builder = src.list_objects_v2().bucket(&req.source.bucket);
        if let Some(token) = continuation.take() {
            builder = builder.continuation_token(token);
        }

        match builder.send().await {
            Ok(out) => {
                for obj in out.contents.unwrap_or_default() {
                    if let Some(k) = obj.key {
                        keys.push(k);
                    }
                }
                if out.is_truncated.unwrap_or(false) {
                    continuation = out.next_continuation_token;
                } else {
                    break;
                }
            }
            Err(e) => {
                let msg = format!("Failed to list objects: {e}");
                let _ = tx.send(ProgressEvent {
                    current: 0,
                    total: 0,
                    current_file: String::new(),
                    status: "error".to_string(),
                    error: Some(msg),
                });
                let _ = db_finish(&db, &id, "error", 0, 0, 0).await;
                return;
            }
        }
    }

    let total = keys.len() as u64;
    let _ = db_set_total(&db, &id, total as i64).await;

    let mut current: u64 = 0;
    let mut error_count: u64 = 0;
    let mut db_tick: u64 = 0;
    const DB_INTERVAL: u64 = 25;

    for key in &keys {
        let get_result = src
            .get_object()
            .bucket(&req.source.bucket)
            .key(key)
            .send()
            .await;

        let copy_err: Option<String> = match get_result {
            Ok(obj) => {
                let content_type = obj.content_type.clone();
                let content_length = obj.content_length;
                let body = obj.body;

                let mut put = dst
                    .put_object()
                    .bucket(&req.destination.bucket)
                    .key(key)
                    .body(body);

                if let Some(ct) = content_type {
                    put = put.content_type(ct);
                }
                if let Some(cl) = content_length {
                    put = put.content_length(cl);
                }

                match put.send().await {
                    Ok(_) => None,
                    Err(e) => Some(format!("PUT failed '{key}': {e}")),
                }
            }
            Err(e) => Some(format!("GET failed '{key}': {e}")),
        };

        if copy_err.is_some() {
            error_count += 1;
        }
        current += 1;
        db_tick += 1;

        let _ = tx.send(ProgressEvent {
            current,
            total,
            current_file: key.clone(),
            status: "running".to_string(),
            error: copy_err,
        });

        if db_tick >= DB_INTERVAL {
            db_tick = 0;
            let _ = db_update_progress(&db, &id, current as i64, error_count as i64).await;
        }
    }

    let _ = db_finish(
        &db,
        &id,
        "complete",
        current as i64,
        total as i64,
        error_count as i64,
    )
    .await;

    let _ = tx.send(ProgressEvent {
        current: total,
        total,
        current_file: String::new(),
        status: "complete".to_string(),
        error: None,
    });
}

// ─── Main ─────────────────────────────────────────────────────────────────────

#[tokio::main]
async fn main() {
    dotenvy::dotenv().ok();
    tracing_subscriber::fmt::init();

    let database_url =
        std::env::var("DATABASE_URL").expect("DATABASE_URL must be set in .env");

    let db = PgPool::connect(&database_url)
        .await
        .expect("Failed to connect to PostgreSQL");

    setup_db(&db).await.expect("Failed to initialize database tables");
    tracing::info!("Database connected");

    let state = Arc::new(AppState {
        channels: DashMap::new(),
        db,
    });

    let app = Router::new()
        .route("/", get(index))
        .route("/api/migrate", post(start_migration))
        .route("/api/progress/:id", get(migration_progress))
        .route("/api/history", get(get_history))
        .route("/api/history/:id", get(get_migration_detail))
        .with_state(state);

    let addr = "0.0.0.0:8010";
    println!("Server running at http://{addr}");
    tracing::info!("Server running at http://{addr}");

    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    axum::serve(listener, app).await.unwrap();
}
