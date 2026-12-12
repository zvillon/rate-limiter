# rate-limiter

A Go HTTP service that ingests events from client applications, applies a per-API-key rate limit, and stores accepted events in PostgreSQL in batches.

The Go module is named `github.com/zvillon/pulse-ingest`.

## How it works

```mermaid
flowchart LR
    Client["Client<br/>(HTTP / k6)"]
    RL["Rate Limiter (Redis)<br/>X-API-Key · Fixed Window<br/>Atomic Lua (2000 req/min)"]
    Handler["Go API Handler<br/>JSON Decode & Validation"]
    Queue["In-Memory Queue<br/>Buffered Go Channel (50k)"]
    Worker["Batch Worker<br/>Background Goroutine<br/>(250 rows or 500ms)"]
    PG["PostgreSQL<br/>events table (JSONB)<br/>Bulk COPY protocol"]

    Client -- "POST /v1/events" --> RL
    RL -- "Quota exceeded (429)" --> Client
    RL -- "Allowed" --> Handler
    Handler -- "202 Accepted" --> Client
    Handler -- "Enqueue" --> Queue
    Queue -- "Consume" --> Worker
    Worker -- "Bulk COPY" --> PG
```

1. **Rate limiting.** Each request must carry an `X-API-Key` header. Redis counts requests per key in a fixed window (2000 requests per minute). Requests over the limit get `429 Too Many Requests`.
2. **Validation.** The handler decodes the JSON body and requires `source` and `type`. A missing `timestamp` is set to the current UTC time.
3. **Queueing.** The event goes into a buffered channel. If the buffer is full, the API returns `503 Service Unavailable` instead of blocking.
4. **Batching.** A background worker collects events and flushes them to PostgreSQL when a batch reaches 250 events or when 500 ms pass without a flush.
5. **Storage.** Batches are written with PostgreSQL `COPY`, which is much faster than row-by-row inserts.
6. **Graceful shutdown.** On `SIGINT` or `SIGTERM`, the server stops accepting requests and the worker flushes whatever is still in the queue before exiting.

## Specs

| Item                | Value                                                      |
| ------------------- | ---------------------------------------------------------- |
| Language            | Go (`go 1.27.4` in `go.mod`)                               |
| HTTP                | Standard library `net/http` with `ServeMux` method routing |
| Rate limit          | 2000 requests per minute per `X-API-Key` (fixed window)    |
| Ingest queue        | 50,000 events (in memory, bounded)                         |
| Batch size          | 250 events                                                 |
| Flush interval      | 500 ms                                                     |
| Flush timeout       | 5 s per batch                                              |
| Startup timeout     | 5 s (Redis and PostgreSQL connection checks)               |
| Shutdown timeout    | 5 s                                                        |
| Read header timeout | 5 s                                                        |

## Tech stack

| Component            | Technology                                                               |
| -------------------- | ------------------------------------------------------------------------ |
| API server           | Go standard library                                                      |
| Rate limiting        | Redis 7 with `go-redis/v9`, using an atomic `INCR` + `EXPIRE` Lua script |
| Event storage        | PostgreSQL 16 with `pgx/v5` (`pgxpool`, `CopyFrom`)                      |
| Configuration        | Environment variables, loaded from `.env` with `godotenv`                |
| Local infrastructure | Docker Compose                                                           |
| Load testing         | [k6](https://k6.io/)                                                     |

### Go dependencies

- `github.com/redis/go-redis/v9`
- `github.com/jackc/pgx/v5`
- `github.com/joho/godotenv`

## Project structure

```
.
├── cmd/api/
│   ├── main.go          # Wiring, routes, startup and graceful shutdown
│   └── handler.go       # POST /v1/events and GET /health handlers
├── internal/
│   ├── config/          # Loads and validates environment variables
│   ├── ingest/          # Event model, bounded queue and batch worker
│   ├── ratelimit/       # Redis-backed rate-limit middleware
│   └── storage/         # PostgreSQL store (batch insert via COPY)
├── benchmarks/
│   └── load_test.js     # k6 load test
├── init.sql             # Database schema (runs on first container start)
├── docker-compose.yml   # Redis and PostgreSQL services
├── request.http         # Sample requests for VS Code REST Client
├── .env.example         # Required environment variables
└── go.mod
```

## Data model

The `events` table is created by `init.sql`:

| Column       | Type          | Notes                              |
| ------------ | ------------- | ---------------------------------- |
| `id`         | `BIGSERIAL`   | Primary key                        |
| `source`     | `TEXT`        | Required                           |
| `type`       | `TEXT`        | Required                           |
| `payload`    | `JSONB`       | Optional                           |
| `created_at` | `TIMESTAMPTZ` | Required; defaults to receive time |

An index on `(source, created_at DESC)` supports per-source time-range queries.

## API

### `GET /health`

Returns `200 OK` with `{"status":"ok"}`.

### `POST /v1/events`

Headers:

| Header         | Required | Description                             |
| -------------- | -------- | --------------------------------------- |
| `X-API-Key`    | Yes      | Identifies the client for rate limiting |
| `Content-Type` | Yes      | `application/json`                      |

Body:

```json
{
  "source": "checkout-service",
  "type": "payment.succeeded",
  "payload": {
    "amount": 49.9,
    "currency": "EUR"
  },
  "timestamp": "2026-12-11T10:00:00Z"
}
```

| Field       | Required | Description                                      |
| ----------- | -------- | ------------------------------------------------ |
| `source`    | Yes      | Name of the producing service                    |
| `type`      | Yes      | Event name                                       |
| `payload`   | No       | Any JSON object                                  |
| `timestamp` | No       | RFC 3339 time; defaults to the server's UTC time |

Responses:

| Status                      | Meaning                                          |
| --------------------------- | ------------------------------------------------ |
| `202 Accepted`              | Event queued for storage                         |
| `400 Bad Request`           | Invalid JSON, or `source` / `type` missing       |
| `401 Unauthorized`          | `X-API-Key` header missing                       |
| `429 Too Many Requests`     | Rate limit exceeded; `Retry-After` header is set |
| `500 Internal Server Error` | Rate limiter could not reach Redis               |
| `503 Service Unavailable`   | Ingest queue is full                             |

Every rate-limited response includes `X-RateLimit-Limit` and `X-RateLimit-Remaining`.

Note that `202` means the event was queued, not yet written. A failed database write is logged by the worker and the event is dropped.

## Configuration

Copy `.env.example` to `.env` and fill in the values:

| Variable            | Description                                 | Example     |
| ------------------- | ------------------------------------------- | ----------- |
| `SERVER_DOMAIN`     | Host for Redis and PostgreSQL               | `localhost` |
| `SERVER_PORT`       | Port the API listens on (without the colon) | `8080`      |
| `REDIS_PORT`        | Redis port on the host                      | `6379`      |
| `POSTGRES_PORT`     | PostgreSQL port on the host                 | `5432`      |
| `POSTGRES_USER`     | PostgreSQL user                             | `postgres`  |
| `POSTGRES_PASSWORD` | PostgreSQL password                         | `change-me` |
| `POSTGRES_DB`       | PostgreSQL database name                    | `events`    |

All variables are required. The app exits at startup if any are missing.

## Getting started

### Prerequisites

- Go 1.27 or newer
- Docker and Docker Compose
- [k6](https://k6.io/docs/get-started/installation/) (optional, for load tests)

### 1. Configure the environment

```bash
cp .env.example .env
# edit .env with your values
```

### 2. Start Redis and PostgreSQL

```bash
docker compose up -d
```

This starts `redis:7-alpine` and `postgres:16-alpine`. The PostgreSQL container runs `init.sql` the first time it starts with an empty data volume.

### 3. Run the API

```bash
go mod download
go run ./cmd/api
```

You should see the Redis and PostgreSQL connection messages, then `Server is listening on :<SERVER_PORT>`.

### 4. Send a test request

```bash
curl -i -X POST http://localhost:8080/v1/events \
  -H "Content-Type: application/json" \
  -H "X-API-Key: client-key-1" \
  -d '{"source":"checkout-service","type":"payment.succeeded","payload":{"amount":49.90,"currency":"EUR"}}'
```

Or open `request.http` in VS Code with the REST Client extension.

## Load testing

`benchmarks/load_test.js` is a k6 script. It ramps up to 100 virtual users over 25 seconds and posts events using 10 rotating API keys. Each response must be `202` or `429`.

```bash
k6 run benchmarks/load_test.js
```

The API must be running on `localhost:8080`.

## Development

```bash
go build ./...      # compile
go vet ./...        # static checks
go run ./cmd/api    # run locally
```

## Known limitations

- **In-memory queue.** Events still in the queue are lost if the process crashes. Only a graceful shutdown drains them.
- **No retries.** A failed batch insert is logged and dropped.
- **Fixed-window limit.** Clients can send up to twice the limit around a window boundary.
- **No authentication.** `X-API-Key` is only used to group requests for rate limiting. Keys are not validated against a list.
- **Single instance.** The queue is local to each process. Running several instances works for rate limiting (shared in Redis) but each instance batches its own events.
