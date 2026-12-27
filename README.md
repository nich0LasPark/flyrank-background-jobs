# Background Report API (`BE-06` / W4 · A7: Your First Background Job)

A FastAPI + **Inngest** asynchronous job API built for the **FlyRank AI Internship (Backend AI Engineering — `BE-06` / A7)**. Slow work (~8-second report generation) is offloaded from HTTP request handlers into durable background functions: `POST /reports` returns `202 Accepted` in milliseconds, `GET /reports/{id}` exposes eventual-consistency polling (`pending` → `done` / `failed`), failed runs retry with backoff, and a scheduled cron function logs periodic health summaries with no incoming request.

---

## Quick Start (Two Terminals)

### Prerequisites
- Python 3.10+
- Node.js 18+ (for the free local Inngest Dev Server — no account or credit card required)

### Terminal 1 — Start the FastAPI Server

```bash
git clone https://github.com/nich0LasPark/flyrank-background-jobs.git
cd flyrank-background-jobs

python -m venv .venv
# Windows (PowerShell):
.\.venv\Scripts\Activate.ps1
# macOS / Linux:
# source .venv/bin/activate

pip install -r requirements.txt

# Windows (PowerShell):
$env:INNGEST_DEV="1"; uvicorn main:app --reload --port 8000
# macOS / Linux:
# INNGEST_DEV=1 uvicorn main:app --reload --port 8000
```

### Terminal 2 — Start the Inngest Dev Server

```bash
npx inngest-cli@latest dev -u http://127.0.0.1:8000/api/inngest
```

Open the local Inngest Dashboard at **http://localhost:8288** (and FastAPI Swagger UI at **http://localhost:8000/docs**).

---

## Endpoints & Inngest Functions

### HTTP Endpoints

| Method | Path | Description | Status Codes |
| :--- | :--- | :--- | :--- |
| `GET` | `/health` | Health check (`{"status": "ok"}`) | `200` |
| `POST` | `/reports` | Validate `topic`, store `pending` record, emit `report/requested` event, return immediately | `202`, `400` |
| `GET` | `/reports/{id}` | Poll report status (`pending`, `done` + `result`, or `failed`) | `200`, `404` |
| `GET` | `/reports` | List all reports and their current statuses | `200` |
| `ANY` | `/api/inngest` | Inngest SDK endpoint serving registered functions | `200` |

### Inngest Background Functions

| Function ID | Trigger | Behavior | Retries |
| :--- | :--- | :--- | :--- |
| `say-hello` | Event `test/hello` | Sleeps 5s (`step.sleep`), returns `"Hello from the background!"` | Default |
| `make-report` | Event `report/requested` | `step.sleep("do-the-slow-work", 8s)` → `step.run("build-report")` (idempotent, writes `outbox/<id>.txt`; raises on `topic="fail"`) | `2` (3 total attempts) + `on_failure` |
| `heartbeat` | Cron `* * * * *` | Every minute, counts `pending`, `done`, and `failed` reports and logs a one-line summary | Default |

---

## Verified Proof (`202 Accepted` → Immediate Poll → Completed Poll)

```http
# 1. POST /reports {"topic":"cats"} — answered in 24ms!
HTTP/1.1 202 Accepted
date: Sun, 27 Dec 2026 12:45:53 GMT
server: uvicorn
content-type: application/json

{"id":"3cdf246e-9700-4e13-9fb8-3a4524151c34","status":"pending"}

# 2. Immediate poll: GET /reports/3cdf246e-9700-4e13-9fb8-3a4524151c34
HTTP/1.1 200 OK
content-type: application/json

{"id":"3cdf246e-9700-4e13-9fb8-3a4524151c34","topic":"cats","status":"pending","result":null}

# 3. Poll ~10 seconds later: GET /reports/3cdf246e-9700-4e13-9fb8-3a4524151c34
HTTP/1.1 200 OK
content-type: application/json

{"id":"3cdf246e-9700-4e13-9fb8-3a4524151c34","topic":"cats","status":"done","result":"Background report for 'cats': generated asynchronously after 8s simulated work at 2026-12-27T12:46:01Z.","outbox_file":"outbox/3cdf246e-9700-4e13-9fb8-3a4524151c34.txt","completed_at":"2026-12-27T12:46:01Z"}

# 4. Bad input rejected at the door (no event sent): POST /reports {}
HTTP/1.1 400 Bad Request
content-type: application/json

{"error":"Field 'topic' is required and cannot be empty"}
```

---

## Reflections (Stages 3, 4 & Idempotency)

- **Stage 3 — Rejecting bad input vs. retrying failures:** A missing `topic` is a permanent client input error that will never succeed no matter how many times you retry it, so it must be rejected immediately at the API door with `400 Bad Request`; only transient runtime failures (network hiccups, downstream timeouts, broken workers) belong in a retry queue with backoff.
- **Stage 4 — Cron expressions (UTC):**
  - To run every day at **08:00**, use `0 8 * * *`.
  - To run every **Sunday at 22:00**, use `0 22 * * 0`.
- **Idempotency:** Distributed queues guarantee at-least-once delivery, so checking whether a report is already `done` before rebuilding ensures duplicate `report/requested` events never duplicate work or corrupt files.

---

## Inngest Dev Server Dashboard (`http://localhost:8288/runs`)

Shows all three functions in action: `say-hello` (`Completed`), `make-report` (`Completed` for `cats`, `Failed` after 3 attempts for `fail` + `make-report (failure)` handler), and recurring `heartbeat` cron runs (`* * * * *`):

![Inngest Dev Server Dashboard](docs/inngest-dashboard.png)
