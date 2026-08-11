# Reddit Data Ingestion Platform

A production-grade **data ingestion service** for Reddit — not a scraper script.
It collects posts and comments through Reddit's official OAuth Data API, stores
them in PostgreSQL, resumes from checkpoints after any failure, never downloads
the same record twice, and runs on roughly **$0–7/month** of infrastructure.

```
FastAPI  →  Service layer  →  Reddit client (OAuth + rate limiter)  →  PostgreSQL
                ↑
         APScheduler / cron / GitHub Actions
```

No Redis. No Kafka. No Elasticsearch. No Kubernetes. No Celery. No LLM anywhere in
the ingestion path.

---

## Table of contents

1. [What it does](#1-what-it-does) · 2. [Architecture](#2-architecture) ·
3. [Features](#3-features) · 4. [Reddit API setup](#4-reddit-api-setup) ·
5. [OAuth](#5-oauth-setup) · 6. [Environment variables](#6-environment-variables) ·
7. [Local setup](#7-local-setup) · 8. [Docker](#8-docker-setup) ·
9. [Migrations](#9-database-migrations) · 10. [Running the worker](#10-running-the-worker) ·
11. [Creating a job](#11-creating-a-job) · 12. [Exporting](#12-exporting-data) ·
13. [Monitoring](#13-monitoring) · 14. [Testing](#14-testing) ·
15. [Deployment](#15-deployment) · 16. [Cost](#16-cost) ·
17. [Reddit API limitations](#17-reddit-api-limitations) ·
18. [Data retention](#18-data-retention) · 19. [Security](#19-security) ·
20. [Troubleshooting](#20-troubleshooting)

---

## 1. What it does

You describe *what* you want collected; the system works out *what it actually
needs to fetch*, and fetches only that.

```json
{
  "subreddits": ["technology", "programming", "artificialintelligence"],
  "include_comments": true
}
```

From that it will:

1. Create an ingestion job with an idempotency key (a re-submission returns the
   same job rather than duplicating work).
2. Compare each subreddit against its checkpoint to determine what is new.
3. Page through `/new` until it reaches records it already has, then **stop**.
4. Normalize, validate, and bulk-upsert in batched transactions.
5. Advance the checkpoint *in the same transaction* as the rows.
6. Optionally collect comments — only for threads whose comment count changed.
7. Track counters, API requests, latency, and structured errors throughout.

Collection modes: `SUBREDDIT_INCREMENTAL`, `SUBREDDIT_HISTORICAL`, `SEARCH`,
`COMMENT_SYNC`, `REFRESH`. Sorts: `new`, `hot`, `top`, `rising`.

---

## 2. Architecture

Full detail in **[ARCHITECTURE.md](ARCHITECTURE.md)**. The short version:

| Layer | Responsibility |
|---|---|
| `app/api/` | HTTP routes, validation, auth. Never calls Reddit, never emits SQL. |
| `app/services/` | Job orchestration, queries, exports. |
| `app/ingestion/` | Pipeline, normalizer, checkpoints, worker, scheduler, retention. |
| `app/reddit/` | The only module that talks to Reddit: OAuth, rate limiter, retries. |
| `app/database/` | Models, session management, repositories. |

Storage is two-layer: `raw_reddit_responses` (verbatim API payloads, off by
default, retention-capped) and normalized tables (`posts`, `comments`,
`subreddits`, `authors`, `search_matches`, `ingestion_jobs`,
`ingestion_checkpoints`, `api_requests`, `ingestion_errors`, `response_cache`,
`export_jobs`).

**The job queue is a Postgres table.** Workers claim work with
`SELECT … FOR UPDATE SKIP LOCKED`, which gives safe multi-worker execution —
the only thing a message broker would have added, at zero extra cost.

---

## 3. Features

- **Incremental sync with early stop** — requests scale with *new* posts, not total posts
- **Checkpoints written transactionally** with the rows they describe
- **Idempotent upserts** — `ON CONFLICT (reddit_id) DO UPDATE`; re-running never duplicates
- **Tombstone protection** — a `[removed]` payload never erases content already collected
- **Deleted/removed tracking** with a batch `REFRESH` mode (100 ids per request)
- **Centralized rate limiter** — token bucket + concurrency cap, adapts to Reddit's headers
- **Full retry policy** — 429/Retry-After, 5xx backoff with jitter, 401 refresh, circuit breaker
- **Per-record error isolation** — one malformed post never ends a job
- **Streaming exports** — CSV/JSON/JSONL/Parquet at bounded memory
- **Cursor pagination** on every content endpoint
- **Structured JSON logs** with hard credential redaction
- **Operator dashboard** at `/dashboard` — one self-contained page, no build step

---

## 4. Reddit API setup

1. Go to <https://www.reddit.com/prefs/apps> and select **create another app**.
2. Choose a type:
   - **script** — simplest; works with the default `client_credentials` grant.
   - **web app** — needed only if you want user-context access.
3. Set the redirect URI to `http://localhost:8000/auth/reddit/callback`
   (required by the form even for script apps).
4. Copy the **client id** (under the app name) and the **secret**.

Set a real, descriptive User-Agent. Reddit throttles or blocks generic ones, and
impersonating another app violates the terms:

```
REDDIT_USER_AGENT=web:your-company-reddit-platform:v1.0.0 (by /u/your_username)
```

**Review the current [Reddit Data API Terms](https://www.redditinc.com/policies/data-api-terms)
before deploying.** Access tiers, rate limits and commercial-use rules change;
do not assume historical behavior still applies.

---

## 5. OAuth setup

**Default — app-only (`client_credentials`).** Set the id and secret; nothing
else is required. Sufficient for every endpoint this platform uses.

**User context (`authorization_code`).** Set `REDDIT_GRANT_TYPE=authorization_code`
and supply a refresh token:

```python
from app.reddit.oauth import TokenProvider
print(TokenProvider().authorize_url(state="csrf-token-here"))
# visit the URL, approve, then exchange the ?code= value:
#   token = await TokenProvider().exchange_code("<code>")
#   -> put token["refresh_token"] in REDDIT_REFRESH_TOKEN
```

Tokens are held in memory only, refreshed 60s before expiry, and never written to
the database or logs.

---

## 6. Environment variables

Copy `.env.example` to `.env`. **Never commit `.env`.** The complete list is
documented there; the ones that matter most:

| Variable | Default | Why you'd change it |
|---|---|---|
| `DATABASE_URL` | local Postgres | Must use `postgresql+asyncpg://` (auto-corrected if not) |
| `REDDIT_CLIENT_ID` / `_SECRET` | — | Required |
| `REDDIT_USER_AGENT` | placeholder | **Must** be set to a real value |
| `REDDIT_MAX_CONCURRENCY` | `3` | Parallel requests. The rate limiter still governs. |
| `REDDIT_REQUESTS_PER_MINUTE` | `60` | Reddit's documented OAuth budget |
| `REDDIT_MAX_RETRIES` | `5` | Never unbounded |
| `BATCH_SIZE` | `100` | Rows per transaction (100–500 is the useful range) |
| `MAX_PAGES_PER_LISTING` | `10` | 10 × 100 = the ~1000-item listing ceiling |
| `STORE_RAW_RESPONSES` | `false` | Raw JSON is the largest storage cost |
| `POST_RESYNC_MIN_SECONDS` | `3600` | How stale a post must be before re-checking |
| `API_KEYS` | empty | **Empty disables API auth** — required in production |
| `RUN_WORKER_IN_API` | `true` | `false` when workers run as separate processes |

`APP_ENV=production` refuses to start if credentials or `API_KEYS` are missing.

---

## 7. Local setup

```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements-dev.txt
cp .env.example .env        # then fill in your Reddit credentials
alembic upgrade head
uvicorn app.main:app --reload
```

Open <http://localhost:8000/docs> for Swagger, or
<http://localhost:8000/dashboard> for the operator view.

---

## 8. Docker setup

```bash
docker compose up
```

That starts PostgreSQL, waits for it, applies migrations, and serves the API on
`:8000` with the worker running inside the same container. No Redis required.

To scale workers out:

```bash
# set RUN_WORKER_IN_API=false in .env first
docker compose --profile worker up --scale worker=3
```

`FOR UPDATE SKIP LOCKED` makes concurrent workers safe with no further config.

---

## 9. Database migrations

```bash
alembic upgrade head                              # apply
alembic revision --autogenerate -m "add column"   # after editing models
alembic downgrade -1                              # roll back one
reddit-scraper db upgrade                         # equivalent, via the CLI
```

`alembic.ini` deliberately contains **no credentials** — the URL comes from
`Settings` at runtime.

### Indexes

Every index earns its place; the expensive ones are justified:

| Index | Query it serves |
|---|---|
| `posts.reddit_id` (unique) | The deduplication key. Non-negotiable. |
| `(subreddit, created_utc)` | "Latest posts in r/x" and date-range scans |
| `(subreddit, score)` | "Top posts in r/x" |
| `posts.created_utc` | Global chronological listing and retention sweeps |
| `posts.author` **partial** `WHERE NOT deleted` | Author lookups. Partial because `[deleted]` is a huge low-selectivity bucket — indexing it would be pure write cost. |
| `(comments.post_id, created_utc)` | The hottest comment query: one thread, in order |
| `(jobs.status, created_at)` | The worker's claim query |
| `jobs.heartbeat_at` **partial** `WHERE status='RUNNING'` | Stale-job reaper only; ~0 rows most of the time |
| `checkpoints (subreddit, scope, last_created_utc)` | Cross-job resume — lets a new job inherit an existing position |

`raw_reddit_responses` is indexed **only** on `received_at`, because the
retention sweeper is its only reader.

---

## 10. Running the worker

Three shapes, identical ingestion logic:

```bash
reddit-scraper worker run                 # long-running (VPS, container)
reddit-scraper worker run-once            # one pass then exit (cron, Actions, serverless)
reddit-scraper worker run-once --max-jobs 5
```

Swapping schedulers touches exactly one file (`app/ingestion/scheduler.py`) and
nothing in the ingestion path.

### CLI

```bash
reddit-scraper job create --subreddit technology --include-comments
reddit-scraper job status <job_id>
reddit-scraper job list
reddit-scraper sync technology                    # create + run immediately
reddit-scraper export <job_id> --format csv
reddit-scraper cleanup --dry-run
reddit-scraper config                             # effective config, secrets masked
reddit-scraper db check
```

---

## 11. Creating a job

```bash
curl -X POST http://localhost:8000/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "subreddits": ["technology"],
    "include_comments": true
  }'
```

```json
{ "job_id": "3f9a…", "status": "PENDING", "job_type": "SUBREDDIT_INCREMENTAL" }
```

```bash
curl http://localhost:8000/jobs/3f9a…
```

```json
{
  "job_id": "3f9a…",
  "status": "COMPLETED",
  "counters": {
    "posts_fetched": 500, "posts_inserted": 480, "duplicates": 20,
    "comments_fetched": 3200, "errors": 0
  },
  "checkpoints": [{"subreddit": "technology", "last_created_utc": "…", "items_done": 480}]
}
```

`duplicates` counts fetched records that already existed — i.e. the work the
checkpoint saved you. On a healthy incremental schedule it trends toward zero.

### Recurring collection

```bash
curl -X POST http://localhost:8000/jobs -H "Content-Type: application/json" -d '{
  "subreddits": ["technology", "programming"],
  "schedule": "15m"
}'
```

Accepts `5m`, `10m`, `15m`, `30m`, `hourly`, `daily`, or any cron expression.
Schedules live in the database, so a restart or redeploy restores them.

### Search collection

```bash
curl -X POST http://localhost:8000/jobs -H "Content-Type: application/json" -d '{
  "subreddits": ["programming", "artificialintelligence", "LocalLLaMA"],
  "keywords": ["AI agents", "Claude Code", "MCP", "LangChain"]
}'
```

Matches are recorded in `search_matches` (keyword, query, subreddit, post id,
timestamp). One post matching three keywords is stored **once**, linked three
times. Identical searches are served from a TTL cache rather than re-issued.

### Endpoints

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/health`, `/health/ready` | Liveness / readiness (unauthenticated) |
| `POST` | `/jobs` | Create a job (idempotent) |
| `GET` | `/jobs`, `/jobs/{id}` | List / inspect |
| `POST` | `/jobs/{id}/pause`\|`resume`\|`cancel`\|`retry` | Lifecycle |
| `DELETE` | `/jobs/{id}/schedule` | Remove a recurring schedule |
| `GET` | `/posts`, `/posts/{reddit_id}` | Query posts |
| `GET` | `/comments`, `/subreddits` | Query comments / subreddits |
| `GET` | `/jobs/{id}/export`, `/export` | Export data |
| `GET` | `/exports/{id}`, `/exports/{id}/download` | Async export status / download |
| `GET` | `/metrics`, `/metrics/subreddits` | Operational metrics |
| `POST` | `/admin/cleanup` | Run retention now |
| `GET` | `/dashboard`, `/docs`, `/redoc` | UI and API docs |

Filters on `/posts`: `subreddit`, `keyword`, `search`, `author`, `start_date`,
`end_date`, `min_score`, `max_score`, `include_deleted`, `sort`, `order`,
`limit`, `cursor`.

---

## 12. Exporting data

```bash
curl "http://localhost:8000/export?format=csv&subreddit=technology" -o posts.csv
curl "http://localhost:8000/jobs/<job_id>/export?format=parquet" -o posts.parquet
curl "http://localhost:8000/export?format=jsonl&entity=comments" -o comments.jsonl
```

Rows stream from a server-side cursor — memory stays flat whether the result is
1,000 rows or 1,000,000. Above `EXPORT_SYNC_MAX_ROWS` (default 50,000) the
request returns **202** with an `export_id`; poll `/exports/{id}` and download
when it reports `COMPLETED`.

---

## 13. Monitoring

`GET /metrics` returns counters derived from `api_requests` and `ingestion_jobs`:

```
reddit_requests_total          reddit_posts_fetched        ingestion_jobs_running
reddit_requests_failed         reddit_posts_inserted       ingestion_jobs_failed
reddit_rate_limit_hits         reddit_posts_duplicate      posts_stored
reddit_api_latency_p95_ms      reddit_comments_fetched     last_successful_sync
```

Logs are structured JSON with `job_id` bound for the whole run:

```json
{"event":"reddit_request","job_id":"3f9a…","endpoint":"/r/technology/new",
 "status":200,"latency_ms":183,"retries":0,"bytes":48213}
```

Credentials are redacted by a logging processor — secret-named keys are replaced
and bearer tokens are scrubbed from free text.

No Prometheus or Grafana. At this scale the JSON endpoint plus logs answer every
question a metrics stack would, without the cost.

---

## 14. Testing

```bash
pytest tests/unit -q                    # 206 tests, no dependencies
export TEST_DATABASE_URL=postgresql+asyncpg://reddit:reddit@localhost:5432/reddit_test
pytest -q                               # adds 123 integration tests
pytest tests/integration/test_benchmark.py -m benchmark -s   # performance
ruff check app tests && mypy app        # lint and types
```

Tests never contact Reddit — `respx` intercepts every request. The integration
suite requires PostgreSQL because the guarantees under test *are* Postgres
guarantees (`ON CONFLICT … RETURNING xmax`, JSONB, ARRAY, partial indexes,
`SKIP LOCKED`); it skips cleanly when `TEST_DATABASE_URL` is unset.

Failure scenarios explicitly covered (§40): 429 with `Retry-After`, 5xx backoff,
network errors, worker crash mid-job → resume with no duplicates, database
failure → checkpoint not advanced, duplicate posts → no duplicate rows, malformed
records → logged and skipped while the job continues.

---

## 15. Deployment

### Option A — single small VPS (recommended start)

One container runs API + worker + scheduler; Postgres runs alongside.

```bash
git clone <repo> && cd reddit-scraper
cp .env.example .env    # set credentials, APP_ENV=production, API_KEYS=<random>
docker compose up -d
```

*Tradeoff:* cheapest and simplest; a single machine is a single point of failure,
and you own backups. Fine for the workloads this system targets.

### Option B — managed API host + managed Postgres

Deploy the image to Fly.io / Render / Railway; point `DATABASE_URL` at Neon,
Supabase or RDS.

*Tradeoff:* managed backups and failover; costs more, and free tiers often sleep
idle instances — which breaks the in-process scheduler. Set
`RUN_WORKER_IN_API=false` and drive ingestion externally (Option C).

### Option C — scheduled GitHub Actions + managed Postgres

Zero always-on compute. Best for low-volume collection.

```yaml
# .github/workflows/ingest.yml
name: reddit-ingest
on:
  schedule: [{cron: "*/15 * * * *"}]
  workflow_dispatch:
jobs:
  ingest:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with: {python-version: "3.12"}
      - run: pip install -r requirements.txt
      - run: alembic upgrade head
        env: {DATABASE_URL: "${{ secrets.DATABASE_URL }}"}
      - run: python -m app.cli worker run-once --max-jobs 5
        env:
          DATABASE_URL: "${{ secrets.DATABASE_URL }}"
          REDDIT_CLIENT_ID: "${{ secrets.REDDIT_CLIENT_ID }}"
          REDDIT_CLIENT_SECRET: "${{ secrets.REDDIT_CLIENT_SECRET }}"
          REDDIT_USER_AGENT: "${{ vars.REDDIT_USER_AGENT }}"
```

*Tradeoff:* effectively free and nothing to operate; minimum granularity ~5
minutes, jobs are capped at 6 hours, and there is no always-on API to query. Use
the CLI exporter or connect to the database directly.

**Migration path:** C → A → B, with no code changes. Only `RUN_WORKER_IN_API`,
`SCHEDULER_ENABLED` and `DATABASE_URL` differ.

---

## 16. Cost

### Infrastructure

| Item | Option A (VPS) | Option B (managed) | Option C (Actions) |
|---|---|---|---|
| Compute | $5–6/mo (1 vCPU / 1 GB) | $0–7/mo | **$0** (2000 free min/mo) |
| Database | included | $0 free tier → $19/mo | $0 free tier |
| Storage | included | included to ~0.5 GB | included |
| Bandwidth | included (~1 TB) | usually included | free |
| **Total** | **~$6/mo** | **$0–26/mo** | **~$0/mo** |

### Storage per record (measured)

| | With `raw_json` | Without |
|---|---|---|
| Post | ~4–6 KB | ~1.5 KB |
| Comment | ~1.5–2 KB | ~0.5 KB |

100,000 posts + 500,000 comments ≈ **1.4 GB** with raw JSON, **~400 MB**
without. `STORE_RAW_RESPONSES=false` (the default) plus
`RAW_DATA_RETENTION_DAYS=30` keeps growth near-linear in normalized rows.

### API request budget

Monitoring 10 subreddits every 15 minutes:

```
10 subreddits × 96 runs/day  =    960 requests/day   (early stop: 1 request each)
comments, only changed threads ≈  200 requests/day
─────────────────────────────────────────────────
                             ≈  1,160 requests/day  ≈ 0.8/minute
```

Well under the 60/minute OAuth budget. Without checkpoints and early stop the
same coverage would cost roughly **10×** that.

### What each optimization buys

| Lever | Saving |
|---|---|
| Checkpoint + early stop | ~90% of listing requests on steady-state monitoring |
| Comments gated on changed `num_comments` | usually the single largest saving |
| `/api/info` batch refresh | 100× fewer requests than per-post refresh |
| Subreddit metadata TTL cache | 1 request/subreddit/hour instead of per run |
| Postgres as queue + cache | removes a Redis line item entirely |
| Batched upserts | fewer round trips, less WAL |

### Reddit API access — a separate question

**Infrastructure cost is not the same as Reddit access cost.** Reddit's Data API
has free and paid tiers; terms, rate limits and commercial-use rules have changed
before and can change again. Do not assume free access is permanent for
commercial or high-volume use. Check the
[Data API Terms](https://www.redditinc.com/policies/data-api-terms) and, for
commercial use, contact Reddit about a data licensing agreement.

---

## 17. Reddit API limitations

**This system does not claim historical completeness, because the API cannot
provide it.**

- `/r/{sub}/new` paginates back roughly **1000 items**, then stops issuing `after`.
- `/r/{sub}/top?t=all` is likewise capped, and ranked rather than chronological.
- `/search` is depth-limited and its timestamp cursors are unreliable publicly.

Consequences:

| Mode | Guarantee |
|---|---|
| `SUBREDDIT_INCREMENTAL` | **Reliable.** Poll frequently enough that fewer than ~1000 posts appear between runs and coverage is complete. |
| `SUBREDDIT_HISTORICAL` | **Best-effort within the listing window.** |

When a requested `start_date` lies beyond reach, the job still **completes** and
keeps everything it collected, but reports:

```json
{
  "last_error": "historical_data_unavailable",
  "notes": {"coverage": {"technology": {
    "complete": false,
    "oldest_reached_utc": "2026-06-02T…",
    "requested_start_utc": "2015-01-01T…",
    "explanation": "Reddit's listing endpoints stop paginating at roughly 1000 items…"
  }}}
}
```

**Not implemented, deliberately:** CAPTCHA solving, IP/proxy rotation, account
rotation, browser automation to bypass API restrictions, rate-limit evasion, and
unofficial history mirrors. When Reddit denies or throttles access the system
backs off, records the reason, and — if failures persist — opens a circuit
breaker and stops sending traffic.

For deeper history, pursue Reddit's official data licensing rather than a
workaround.

---

## 18. Data retention

```env
RAW_DATA_RETENTION_DAYS=30      # hard delete
API_REQUEST_RETENTION_DAYS=30   # hard delete
POST_RETENTION_DAYS=            # empty = keep forever; when set, SOFT delete
COMMENT_RETENTION_DAYS=
```

The asymmetry is intentional. Raw responses, request logs and cache rows are
derived data and are hard-deleted. Posts and comments are only ever **soft**
deleted — `purged_at` is stamped and the bulky text released, but the row
survives. A misconfigured retention value should never destroy collected content.

```bash
reddit-scraper cleanup --dry-run     # preview
curl -X POST localhost:8000/admin/cleanup
```

Cleanup also runs automatically at `CLEANUP_CRON_HOUR` (default 03:00 UTC).

**Reddit's removal requirements:** run a periodic `REFRESH` job. It re-checks
stored post ids via `/api/info` (100 per request) and updates `deleted`/`removed`
state, so content deleted on Reddit stops being presented as live in your store.

---

## 19. Security

- **Secrets from the environment only.** `.env` is gitignored; `.env.example`
  holds placeholders; `alembic.ini` contains no URL.
- **API authentication** — `X-API-Key` or `Authorization: Bearer`, compared in
  constant time. Empty `API_KEYS` disables auth and is refused in production.
- **Our own rate limiting** — sliding window per principal, `429` + `Retry-After`.
- **Input validation** — Pydantic on every request; subreddit names must match
  Reddit's own `^[A-Za-z0-9_]{2,21}$` before reaching a URL.
- **No arbitrary Reddit URLs.** The client exposes endpoint *methods*, not a
  `get(url)`. There is no code path from user input to an arbitrary request.
- **SQL injection** — every query is a parameterized SQLAlchemy expression.
  `ILIKE` wildcards in user search terms are escaped.
- **Bounded everything** — page sizes, export sizes, request bodies (1 MB),
  retries, and `/api/info` batch sizes.
- **CORS closed by default**; only explicitly listed origins are allowed.
- **Log redaction** — secrets and bearer tokens never reach a sink.
- **Container** runs as an unprivileged user (uid 10001).
- **Path traversal** — export downloads are confined to `EXPORT_DIR`.

---

## 20. Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `RedditAuthError: credentials` | Wrong id/secret, or app type doesn't match the grant. A "script" app needs `client_credentials`. |
| `401` on every request | Check for whitespace in `REDDIT_CLIENT_SECRET`; regenerate at /prefs/apps. |
| `403 Forbidden` on a subreddit | Private, quarantined or banned. Not retried by design — this is not a bug. |
| `404` on a subreddit | Misspelled or banned. Recorded in `ingestion_errors`; the job continues. |
| Frequent `reddit_rate_limit_hits` | Lower `REDDIT_REQUESTS_PER_MINUTE` and `REDDIT_MAX_CONCURRENCY`. The limiter already backs off; this reduces pressure. |
| `RedditCircuitOpen` | 5 consecutive failures. Intentional — check Reddit's status, then wait for `REDDIT_CIRCUIT_RESET_SECONDS`. |
| Job stuck `RUNNING` | The worker died. The reaper requeues it after `JOB_STALE_SECONDS` (900s) and it resumes from its checkpoint. |
| Job `COMPLETED` with `historical_data_unavailable` | Not a failure. Read `notes.coverage` — the API could not reach that far back. |
| Second run collects nothing | Working as designed: the checkpoint says there is nothing new. |
| `sqlalchemy … asyncpg` errors on start | `DATABASE_URL` must be `postgresql+asyncpg://` (auto-corrected, but check for a stale value). |
| Migrations fail on a fresh database | Run `alembic upgrade head`; verify with `reddit-scraper db check`. |
| Export times out | It exceeded `EXPORT_SYNC_MAX_ROWS` — use the async flow (202 → `/exports/{id}`). |
| Dashboard shows nothing | Auth is enabled; append `?key=<API_KEY>` or enter it in the field. |

---

## Optional AI layer (not part of ingestion)

No LLM is used anywhere in the ingestion path — fetching, parsing, deduplicating,
paginating and inserting need none, and adding one would multiply cost for zero
data-quality gain. If semantic enrichment is wanted later, it belongs downstream:

```
Reddit ingestion  →  PostgreSQL  →  [separate AI pipeline]  →  sentiment / topics / entities
```

It reads from the database on its own schedule and writes to its own tables.
Ingestion stays cheap, and an AI outage cannot stop data collection.

---

## License and compliance

You are responsible for complying with Reddit's
[Data API Terms](https://www.redditinc.com/policies/data-api-terms),
[User Agreement](https://www.redditinc.com/policies/user-agreement) and
applicable privacy law. Reddit requires attribution for displayed content, honors
user deletion requests (use the `REFRESH` job), and restricts commercial and
high-volume use. This software provides the mechanisms; using them lawfully is
yours to ensure.
