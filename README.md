# PixelPool

PixelPool is a bulk image processing application that resizes and compresses JPEG and PNG images using a concurrent Go worker pool. Upload up to 100 images, follow live progress, and download optimized JPEG variants from private Cloudflare R2 storage.

## Features

- Drag-and-drop batch uploads with file type, size and dimension validation.
- Up to 100 images per batch, 10 MiB per file and 40 megapixels per image.
- JPEG output at widths 1280, 640 and 320 pixels, quality 80, without upscaling or duplicate sizes.
- Bounded, shared Go worker pool with per-image timeouts, retryable storage operations, durable queue and restart recovery.
- Live Server-Sent Events (SSE), reconnect handling, progress counters and per-image errors.
- Cancellation preserves completed outputs; results are available through expiring preview and download URLs.

## Architecture

```mermaid
flowchart LR
    UI["React + TypeScript<br/>Vite / Tailwind / shadcn"] -->|"Multipart upload"| API["Go HTTP API"]
    UI -->|"GET results / cancel"| API
    API -->|"Progress snapshots via SSE"| UI
    API -->|"Read/write batch and image rows"| DB[("Neon PostgreSQL")]
    API -->|"Original images"| R2[("Private Cloudflare R2")]
    DB -->|"Durable queued jobs"| Pool["Bounded Go worker pool"]
    R2 -->|"Read originals"| Pool
    Pool -->|"Resize + encode JPEG"| Pool
    Pool -->|"Write outputs"| R2
    Pool -->|"Commit status and output metadata"| DB
    API -.->|"Sign object URLs locally"| R2
    UI -->|"Presigned preview/download"| R2
```

The HTTP API streams each uploaded file through a temporary file to R2 and records its metadata in Neon. It only queues the batch after every original has been uploaded successfully. A single shared pool processes the durable jobs; workers commit completed outputs and image statuses atomically, and failed or cancelled jobs have recoverable cleanup metadata. SSE observers share a database polling loop per active batch and cannot block workers.

## Technology stack

| Layer | Technology |
|---|---|
| Backend | Go, net/http, pgxpool, AWS SDK for Go v2, golang.org/x/image |
| Frontend | React, TypeScript, Vite, Tailwind CSS v4, shadcn/ui |
| Database | Neon PostgreSQL |
| Object storage | Cloudflare R2 |
| Testing | Go testing and race detector, Node test runner, Playwright |

No Docker, Redis or additional background services are required.

## Local setup

Install Go 1.27.5 or a compatible newer version and Node.js 24 (with npm). The application is intended for local development and binds the backend to localhost. Authentication and authorization are not implemented, so do not publicly expose it as-is.

Clone the repository:

```bash
git clone https://github.com/its-bismay/pixelpool.git
cd pixelpool
```

### Configure the backend

```bash
cd backend
test -f .env || cp .env.example .env
```

Fill in `backend/.env` locally:

```dotenv
DATABASE_URL=
R2_ACCOUNT_ID=
R2_ACCESS_KEY_ID=
R2_SECRET_ACCESS_KEY=
R2_BUCKET=pixelpool
PORT=8080
FRONTEND_ORIGIN=http://localhost:5173
WORKERS=4
```

1. Create a Neon PostgreSQL database, copy the connection string with `sslmode=require`, and set `DATABASE_URL`.
2. Create a private Cloudflare R2 bucket. Generate an Object Read & Write API token restricted to that bucket. Set the account ID, access key ID, secret access key and bucket name.
3. Do not commit real credentials. The root `.gitignore` excludes both environment files.

Verify all credentials before running the backend:

```bash
go run ./cmd/checkkeys
```

Start the backend (migrations run automatically):

```bash
go run ./cmd/server
```

Check `http://localhost:8080/api/health`.

### Configure the frontend

In a separate terminal, from the repository root:

```bash
cd frontend
npm ci
test -f .env || cp .env.example .env
npm run dev
```

The frontend environment contains only the public API URL:

```dotenv
VITE_API_BASE_URL=http://localhost:8080
```

Open [http://localhost:5173](http://localhost:5173), navigate to the workspace, and upload images. If the environment files already exist, do not overwrite them with the examples.

## API

| Method | Path | Purpose |
|---|---|---|
| GET | `/api/health` | Database health check |
| POST | `/api/batches` | Stream multipart `files` and queue a batch |
| GET | `/api/batches/{id}` | Status, images, output metadata and signed URLs |
| GET | `/api/batches/{id}/events` | SSE progress snapshots |
| POST | `/api/batches/{id}/cancel` | Cancel unfinished work |

Batch progress counts successful and failed images as processed. Cancelled images remain separately counted. A terminal event ends the stream. Download URLs expire after ten minutes; request results again to refresh them.

## Testing

### Verified results (December 26, 2026)

| Check | Result |
|---|---|
| Backend tests with Go race detector | 170 test/subtest passes, 0 failures, 5 opt-in live tests skipped |
| Go static analysis (`go vet`) | Passed |
| Frontend unit tests | 9 passed, 0 failed |
| Frontend lint | Passed with one Fast Refresh warning |
| Frontend TypeScript and production build | Passed |
| Playwright browser tests | 3 blocked at Chrome launch; application assertions not reached |
| Live Neon and R2 credential checks | Passed |
| Live 100-image cloud batch | 100/100 images processed, 0 failures, 300 unique outputs |

The default test suite does not contact cloud services. The live 100-image run below is reported separately and used the configured Neon database and R2 bucket, not a local database.

Run backend unit/race tests and static analysis:

```bash
cd backend
go test -race -count=1 ./...
go vet ./...
```

Run the live integration suite using the configured Neon database and R2 bucket:

```bash
PIXELPOOL_INTEGRATION=1 go test -race -count=1 -v ./...
```

### Full 100-image end-to-end test

Stop the normal PixelPool backend first so no other worker instance can claim the test fixture. Do not run the test concurrently against a database used by another PixelPool process. Verify credentials using `go run ./cmd/checkkeys`, then run from `backend/`:

```bash
PIXELPOOL_BATCH100=1 go test -race -count=1 -timeout=22m -v ./internal/worker -run '^TestLiveBatch100$'
```

This test constructs 50 JPEG and 50 PNG inputs at 1280×720, submits them in a single multipart HTTP request to a temporary test server, and verifies the live SSE progress and the completed results. It expects 100 completed images, zero failures and 300 unique JPEG output records, checks signed preview/download responses at every target width for the first and last result image, and cleans up only test-owned R2 keys and database rows. Cloud API operations and elapsed time depend on the network. The cloud test is separately opt-in because it performs hundreds of object-storage operations.

#### Live cloud batch results

| Metric | Result |
|---|---:|
| Workers | 4 |
| Input images | 100 (50 JPEG, 50 PNG) |
| Images completed | 100 |
| Images failed | 0 |
| Image processing success rate | 100% |
| Generated JPEG output records | 300 |
| Signed preview/download GETs verified | 12 |
| Original upload time | 219.54 s |
| Worker processing time | 264.31 s |
| Worker processing throughput | 0.38 images/s |
| Total upload-to-verification time (excluding cleanup) | 499.00 s |

The live SSE stream, final status, output records and signed JPEG downloads passed their functional assertions. The test returned a failing exit code because its fixture cleanup validator rejected nested output paths. The validator was fixed, its regression test passed, and all 400 fixture-owned R2 objects and corresponding Neon records were removed and verified separately. The full cloud test has not been rerun after the cleanup fix.

Frontend verification, from `frontend/`:

```bash
npm test
npm run lint
npm run build
npm run test:e2e
```

Playwright uses a locally installed Google Chrome and mocked backend responses. It covers upload validation, results/download flow, cancellation and a mobile viewport. To manually verify the cloud-backed UI, run the backend and frontend and upload a small batch in the workspace.

## Benchmarks

Actual measurements are in [BENCHMARKS.md](BENCHMARKS.md). The benchmark processes the same 100 local images in memory, using the production decoder, resizer and encoder. Each trial uses an independent process to measure OS-reported peak RSS. File reads and network/storage/database operations are excluded from timing.

Measured on an Apple M5 using 100 synthetic 1600×900 JPEG/PNG inputs, with three trials for each worker count:

| Workers | Median processing time | Throughput | Median peak RSS | Speedup |
|---:|---:|---:|---:|---:|
| 1 | 2.523 s | 39.63 images/s | 39.95 MiB | 1.00× |
| 4 | 0.752 s | 132.90 images/s | 79.75 MiB | 3.35× |
| 8 | 0.518 s | 193.22 images/s | 129.69 MiB | 4.87× |

These are isolated imaging measurements, not cloud processing rates. Four workers remain the default to balance throughput and memory.

From `backend/`, generate a deterministic dataset and run 3 trials for each of 1, 4 and 8 workers:

```bash
fixture_dir=$(mktemp -d)
go run ./cmd/bench -dir "$fixture_dir/images" -generate -runs 3 -output ../BENCHMARKS-local.md
```

Or benchmark an existing directory with exactly 100 JPEG/PNG images:

```bash
go run ./cmd/bench -dir /path/to/images -runs 3 -output ../BENCHMARKS-local.md
```

Peak RSS measurements currently support macOS and Linux. Synthetic fixtures are not intended to represent all photographic workloads.

## Project structure

```text
backend/
  cmd/checkkeys/  # credential verification
  cmd/server/     # HTTP server and worker pool
  cmd/bench/      # isolated memory-only benchmark
  internal/      # API, config, DB, storage, imaging, workers, SSE
  migrations/    # versioned PostgreSQL schema
frontend/
  src/           # React pages, components and API client
  tests/         # unit and browser tests
spec.md          # application specification
BENCHMARKS.md    # measured processing performance
```

## Limitations

- Local single-instance demo; no authentication, distributed worker coordination or public deployment security.
- No arbitrary output formats, quality controls, upscaling or videos.
- Signed URLs are temporary, not permanent public access. Completed originals and outputs remain in R2 unless explicitly cleaned up; there is no automatic retained-object expiration policy.
- Memory-only imaging benchmarks exclude network, database and browser latency. Cloud results measure a single end-to-end run and vary with network and service conditions.
