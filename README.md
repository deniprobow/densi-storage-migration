# Object Storage Migration Panel

A web-based panel for migrating objects between any S3-compatible storage providers — with real-time progress tracking and a persistent migration history backed by PostgreSQL.

Supports **MinIO**, **Cloudflare R2**, **Wasabi**, **Backblaze B2**, **AWS S3**, and any other S3-compatible endpoint.

---

## Features

- **Side-by-side form** — source storage (A) on the left, destination storage (B) on the right
- **Real-time progress bar** via Server-Sent Events (SSE) — percentage, object count, and current filename
- **Migration history sidebar** — all runs are saved to PostgreSQL; click any entry to reload its configuration
- **Activity log** — every operation is timestamped and logged in the UI
- **Automatic pagination** — handles buckets with thousands of objects transparently
- **Per-object error tracking** — failures are counted and logged without stopping the overall migration
- **Single binary** — the frontend HTML is embedded into the Rust binary; no separate static file server needed

---

## Prerequisites

- [Rust](https://rustup.rs/) 1.75+
- PostgreSQL 13+

---

## Installation

```bash
git clone https://github.com/your-username/migrasi-storage-object.git
cd migrasi-storage-object

cp .env.example .env
# Edit .env with your PostgreSQL credentials
```

Edit `.env`:

```env
DATABASE_URL="postgres://user:password@localhost:5432/your_database"
```

Build and run:

```bash
cargo run --release
```

The server starts at `http://localhost:8010`. The database table is created automatically on first run.

---

## Storage Configuration

| Field | Description | Example |
|---|---|---|
| Endpoint URL | S3-compatible endpoint URL | `https://s3.example.com` |
| Bucket | Bucket name | `my-bucket` |
| Region | Region (optional, defaults to `us-east-1`) | `us-east-1` |
| Access Key | Access key ID | `AKIAIOSFODNN7EXAMPLE` |
| Secret Key | Secret access key | `wJalrXUtnFEMI...` |

### Provider endpoint examples

| Provider | Endpoint |
|---|---|
| AWS S3 | `https://s3.amazonaws.com` |
| Cloudflare R2 | `https://<account-id>.r2.cloudflarestorage.com` |
| MinIO (local) | `http://localhost:9000` |
| Wasabi | `https://s3.wasabisys.com` |
| Backblaze B2 | `https://s3.us-west-004.backblazeb2.com` |

---

## Usage

1. Fill in the **Source Storage (A)** fields — the storage you want to migrate from
2. Fill in the **Destination Storage (B)** fields — the storage you want to migrate to
3. Click **Start Migration**
4. Monitor progress in real-time via the progress bar and activity log
5. Click any entry in the history sidebar to reload its configuration for a re-run

> **Note:** Secret Keys are **not stored** in the database. When reloading a past migration from history, you will need to re-enter the Secret Keys before starting a new run.

---

## Tech Stack

| Component | Library |
|---|---|
| Web server | [Axum](https://github.com/tokio-rs/axum) |
| Async runtime | [Tokio](https://tokio.rs/) |
| S3 client | [aws-sdk-s3](https://github.com/awslabs/aws-sdk-rust) |
| Database | [SQLx](https://github.com/launchbadge/sqlx) + PostgreSQL |
| Real-time updates | Server-Sent Events (SSE) |
| Frontend | Vanilla HTML/CSS/JS (embedded into binary) |

---

## Author

**Deni Probow**

- Website: [deniprobow.com](https://deniprobow.com)
- GitHub: [@deniprobow](https://github.com/deniprobow)
- Telegram: [@deniprobow](https://t.me/deniprobow)

---

## License

MIT
