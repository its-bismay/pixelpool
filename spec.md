# Spec: Bulk Image Processor (Go + React + Neon + Cloudflare R2)

## 0. Rules for the coding agent (read first)

**Do not write any application code until Phase 0 passes.**

- No Docker. No Redis.
- Never print, log or commit secrets. `.env` must be in `.gitignore` before it is created.
- Ask the user to type secrets into `.env` themselves, not into the chat.
- Build one phase at a time. Each phase must run and pass tests before the next.
- Never invent benchmark numbers. Report only measured results.

## Phase 0: Collect and verify keys

1. Check that Go and Node.js (current stable/LTS versions) are installed.
2. Create a root `.gitignore` that excludes environment files at every directory level, and separate environment files: `backend/.env.example` for backend credentials and configuration, and `frontend/.env.example` for public client configuration only.
3. Show the user the instructions in section 1 and ask them to fill in `backend/.env`. Never put backend credentials in `frontend/.env`.
4. Write only a small checker, `backend/cmd/checkkeys`, that:
   - loads `backend/.env` and reports any missing variable by name
   - Neon: connects and runs `SELECT 1`
   - R2: uploads a test object, downloads it, compares the bytes, creates a presigned URL, fetches it, then deletes the object
5. Print PASS or FAIL per check, without secret values.
6. If anything fails, explain the likely cause, ask the user to fix it, and run again.
7. Start Phase 1 only when **every check passes**.

### backend/.env.example

```
DATABASE_URL=
R2_ACCOUNT_ID=
R2_ACCESS_KEY_ID=
R2_SECRET_ACCESS_KEY=
R2_BUCKET=
PORT=8080
FRONTEND_ORIGIN=http://localhost:5173
WORKERS=4
```

### frontend/.env.example

```
VITE_API_BASE_URL=http://localhost:8080
```

## 1. How to get the keys (show this to the user)

### Cloudflare R2

1. Sign in at https://dash.cloudflare.com.
2. Open **R2 object storage**. Activate R2 if asked (Cloudflare may ask for a payment method; check the current free tier limits).
3. Click **Create bucket**, name it (e.g. `image-processor`) and keep it private. Put the name in `R2_BUCKET`.
4. Go to the R2 **Overview** page. Under **Account Details**, click **Manage** next to **API Tokens**.
5. Choose **Create Account API token** (or **Create User API token**).
6. Select **Object Read & Write** and limit it to your bucket.
7. Create the token, then copy:
   - **Access Key ID** into `R2_ACCESS_KEY_ID`
   - **Secret Access Key** (the "password") into `R2_SECRET_ACCESS_KEY`. It is shown only once.
8. Copy your **Account ID** from the dashboard into `R2_ACCOUNT_ID`.

The S3 endpoint is `https://<ACCOUNT_ID>.r2.cloudflarestorage.com`, region `auto`. Buckets created with a jurisdiction (EU, US, FedRAMP) need that jurisdiction's endpoint.

### Neon

1. Sign in at https://console.neon.tech and create a project.
2. Click **Connect** and copy the connection string.
3. Paste it into `DATABASE_URL`, keeping `sslmode=require`.

## 2. Product

A user uploads a batch of images. The Go server resizes and compresses them with a goroutine worker pool, stores the results in R2, and shows live progress.

- Input: JPEG and PNG, up to 100 files, 10 MB each. Reject images over 40 megapixels.
- Output: JPEG at widths 1280, 640 and 320 (never upscale), quality 80. Transparent areas become white.
- Not in scope: login, payments, video. It is a demo, so bind to localhost unless access control is added.

## 3. Stack

- Backend: Go, `net/http`, `pgx` (pool), AWS SDK for Go v2 (S3), `golang.org/x/image/draw`
- Frontend: React, TypeScript, Vite
- Database: Neon Postgres. Storage: Cloudflare R2.

```
backend/
  cmd/server/  cmd/checkkeys/  cmd/bench/
  internal/{config,api,db,storage,imaging,worker,progress}/
  migrations/
frontend/
  src/{api,components,pages}/
```

## 4. Database

- `batches`: id (uuid), status, total, done, failed, workers, processing_ms, processing_started_at, created_at
- `images`: id (uuid), batch_id (FK, indexed), original_name, original_key, status, error, cleanup_pending, created_at
- `outputs`: id, image_id (FK), width, r2_key, size_bytes

Statuses: `uploading`, `queued`, `processing`, `done`, `failed`, `cancelled`.

Batch processing time measures wall-clock milliseconds from the first claim through completion or cancellation, including restart downtime. A batch finishes as `failed` if any image failed, after all remaining images finish. Cancellation retains completed images and marks the remaining images cancelled. The `cleanup_pending` flag keeps partial output cleanup recoverable after a crash.

## 5. API

| Method | Path | Purpose |
|---|---|---|
| POST | `/api/batches` | Multipart upload, returns batch id |
| GET | `/api/batches/{id}` | Status and results with presigned download URLs |
| GET | `/api/batches/{id}/events` | Progress via Server-Sent Events |
| POST | `/api/batches/{id}/cancel` | Cancel processing |
| GET | `/api/health` | Health check |

Stream uploads to R2 instead of holding the whole batch in memory. Generate R2 keys from ids, never from user filenames. Allow CORS only from `FRONTEND_ORIGIN`.

**Results:** `GET /api/batches/{id}` returns batch status, counters (`total`, `done`, `failed`, `cancelled`, `queued`, `processing`, `uploading`), worker count, processing time, `processed`, `progress_percent`, `terminal`, and an `images` array. Each image includes its original name, status, error (if any), and an `outputs` array. Only completed images expose output metadata (id, width, size in bytes, filename) and signed `preview_url` / `download_url` links with `expires_at`. Links expire after ten minutes; request results again for fresh links. The R2 bucket stays private.

**Progress:** `GET /api/batches/{id}/events` sends an immediate named `progress` SSE event and subsequent full counter snapshots, without image output links. `processed = done + failed`; the percentage excludes cancelled images and uses integer floor rounding. A completed, failed or cancelled batch has `terminal: true`; the final event closes the stream. Clients should close their EventSource on a terminal event and fetch results. Reconnects get a current snapshot rather than historical event replay. Idle streams send heartbeat comments every 15 seconds. A temporary read failure sends an `unavailable` event and closes the stream for reconnect.

SSE subscribers share one database polling loop per active batch (one-second interval). Each subscriber has a one-snapshot buffer: newer snapshots replace obsolete ones, and slow subscribers cannot block workers. Per-write deadlines bound stalled HTTP writes.

## 6. Concurrency requirements

- One shared pool of `WORKERS` goroutines (1–100, default 4) reads jobs from a buffered channel. The demo runs one backend instance per database; the durable queue is polled as a fallback to non-blocking in-process notifications.
- `context.Context` handles cancellation and per-image timeouts (60 s).
- `sync.WaitGroup` for graceful shutdown.
- One failed or panicking image must not stop the batch.
- Retry R2 errors up to 3 times with backoff.
- A slow SSE client must never block a worker.
- On restart, re-queue images left in `queued` or `processing`, without duplicating outputs.
- `go test -race ./...` must pass.

## 7. Frontend

- Drag and drop with client-side type and size checks
- Upload progress, then live processing progress
- Results grid with download links and per-image errors
- Cancel button

The React TypeScript frontend uses Vite, Tailwind CSS v4 and shadcn preset `b3G1WYC2fA`. The homepage introduces the workflow; the workspace at `/#/workspace` accepts files with client-side byte, type, header and megapixel checks, displays upload progress, then follows SSE with GET polling as a fallback. Batch IDs are retained in the URL so refreshing the page resumes the same batch. Results include per-image status, error details, size selection, preview and download links; expired links can be refreshed. The frontend runs on localhost:5173 and uses its own public `VITE_API_BASE_URL` setting.

## 8. Benchmark

`cmd/bench` processes the same local folder of 100 images **in memory** (no network or database) with 1, 4 and 8 workers.

- Run each setting at least 3 times and report the median.
- Record CPU model, core count, image dimensions, total time, images per second and peak memory.
- Write the results to `BENCHMARKS.md`.

## 9. Phases

1. Server, config, migrations, health check
2. Image resizing with unit tests
3. Upload API and R2 storage
4. Worker pool, cancellation, recovery
5. SSE progress and results API
6. React frontend
7. Benchmark, README with setup steps and architecture diagram

## 10. Done when

- A 100-image batch completes end to end
- Cancel and restart recovery work
- Race tests pass
- `BENCHMARKS.md` holds real measurements
- No secrets are in git history
