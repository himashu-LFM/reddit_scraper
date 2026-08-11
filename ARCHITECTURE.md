# Architecture

A Reddit data ingestion **service** (not a scraper script). Everything routes through
Reddit's official OAuth Data API, through one rate limiter, into PostgreSQL.

---

## 1. Component map

```
                    ┌──────────────────────────────┐
  operator ────────▶│  CLI (typer)                 │
  HTTP client ─────▶│  FastAPI  (api/routes/*)     │  auth: X-API-Key / Bearer
                    └───────────────┬──────────────┘
                                    │ never touches Reddit directly
                                    ▼
                    ┌──────────────────────────────┐
                    │  Service layer               │  job_service, post_service,
                    │  (services/*)                │  comment_service, export_service
                    └───────────────┬──────────────┘
                                    ▼
        ┌───────────────────────────────────────────────────┐
        │  Ingestion runtime                                │
        │  scheduler ──▶ claim job (FOR UPDATE SKIP LOCKED) │
        │            ──▶ pipeline ──▶ posts / comments      │
        │            ──▶ checkpoints ──▶ retention          │
        └───────────────────────────┬───────────────────────┘
                                    ▼
        ┌───────────────────────────────────────────────────┐
        │  RedditClient (reddit/client.py)                  │
        │   oauth.py  → token cache + refresh                │
        │   rate_limiter.py → global token bucket + headers  │
        │   retry.py  → backoff, jitter, circuit breaker     │
        │   httpx.AsyncClient → pooled connections           │
        └───────────────────────────┬───────────────────────┘
                                    ▼
                         ┌────────────────────┐
                         │    PostgreSQL      │
                         └────────────────────┘
```

There is no Redis, no Kafka, no Elasticsearch, no Kubernetes, no Celery. The job
queue, the response cache and the metrics store are all Postgres tables. That is a
deliberate cost decision, revisited only if a measured need appears (see §8).

### Layering rule

`route → service → (repository | reddit client) → database`

Routes never construct a `RedditClient`, never emit SQL, and never import
`ingestion.*`. This keeps every stage independently unit-testable with the layer
below mocked.

---

## 2. Storage: two layers

**Layer 1 — raw.** `raw_reddit_responses` holds the verbatim JSON envelope with the
endpoint, request params and status code. It exists so a normalization bug can be
replayed rather than re-fetched (a re-fetch costs API quota; a replay costs nothing).
It is *off by default* (`STORE_RAW_RESPONSES=false`) and, when on, is pruned by
`RAW_DATA_RETENTION_DAYS`. Raw JSON is the single largest storage line item, so
retaining it forever is the default-wrong choice.

**Layer 2 — normalized.** `subreddits`, `authors`, `posts`, `comments`,
`search_matches`, `ingestion_jobs`, `ingestion_checkpoints`, `api_requests`,
`ingestion_errors`, `export_jobs`, `response_cache`. Typed columns, analytics
indexes, uniqueness constraints. Each post/comment *also* keeps its own trimmed
`raw_json` so fields we did not model are not lost.

---

## 3. Ingestion flow

```
Reddit API
   │  RedditClient.paginate(after=…)
   ▼
Rate limiter (token bucket, global)         ── blocks before the socket opens
   ▼
Retry wrapper (429/5xx/network)             ── Retry-After honored, capped attempts
   ▼
Response validation (pydantic Listing)      ── malformed → error row, keep going
   ▼
Normalizer (thing → PostRecord)             ── missing fields → NULL, never raise
   ▼
Batch accumulator (BATCH_SIZE, default 100)
   ▼
Bulk upsert  INSERT … ON CONFLICT (reddit_id) DO UPDATE
   ▼
COMMIT  ──────────────┐
   ▼                  │ same transaction
Checkpoint update ────┘
   ▼
Job counters + metrics
```

Two invariants:

1. **The checkpoint moves in the same transaction as the rows it describes.** A
   crash between the two is impossible, so a restart re-reads at most one page.
2. **Per-record failures never kill the job.** A malformed `thing` increments
   `failed_record_count` and writes an `ingestion_errors` row; the batch continues.

### Early-stop

During incremental sync, pagination halts as soon as a page yields no post newer
than `last_created_utc` **and** no post id we have not seen. That is the single
biggest API-request saving in the system: monitoring a quiet subreddit costs one
request per run, not one request per 100 historical posts.

---

## 4. Incremental vs historical — the honest version

The Data API's listing endpoints are **not** a historical archive:

* `/r/{sub}/new` paginates back roughly 1000 items (`after` stops yielding).
* `/r/{sub}/top?t=all` also caps near 1000, ranked, not chronological.
* `/search` with `restrict_sr` is likewise depth-limited and its
  `timestamp` cursor operators are not reliable on the public API.

So:

* **`SUBREDDIT_INCREMENTAL`** — supported without qualification. Poll `/new`,
  compare against the checkpoint, stop early. This is the mode the system is
  optimized for.
* **`SUBREDDIT_HISTORICAL`** — supported *best-effort within the listing window*.
  The job runs, records exactly which portion of the requested range it could
  reach, and if the requested `start_date` predates the oldest reachable post it
  finalizes with `historical_data_unavailable` in `last_error` plus a structured
  `coverage` block in `notes` (`oldest_reached_utc`, `requested_start_utc`,
  `pages_exhausted`). Data already collected is kept — the flag describes coverage,
  not failure.

No Pushshift mirror, no unofficial endpoint, no proxy rotation. Where the official
API cannot reach, the system says so.

---

## 5. Reddit client

* **OAuth.** `client_credentials` for app-only reads; `authorization_code` +
  refresh for user-context deployments. Tokens are cached in memory with a 60 s
  safety margin, refreshed on expiry and on a single 401 retry. Secrets come from
  env only and are never logged — the logging config carries a redaction filter.
* **User-Agent.** Required, explicit, configurable
  (`platform:app-id:version (by /u/user)`). No impersonation.
* **Rate limiter.** One `AsyncTokenBucket` shared by every request, plus an
  `asyncio.Semaphore` for concurrency (default 3). Reddit's
  `X-Ratelimit-Remaining` / `X-Ratelimit-Reset` response headers *adaptively narrow*
  the bucket when the server says we are close to the ceiling. The limiter is the
  final authority — concurrency settings can only make traffic slower, never faster.
* **Retry policy.**

  | status | action |
  |---|---|
  | 429 | sleep `Retry-After` (or reset header), retry, count a rate-limit hit |
  | 500/502/503/504 | exponential backoff + full jitter, retry |
  | network / timeout | same as 5xx |
  | 401 | refresh token once, retry once |
  | 403 | no retry — surfaced as `RedditForbidden` |
  | 404 | no retry — recorded, caller continues |

  `REDDIT_MAX_RETRIES` (default 5) caps every path. There is no unbounded retry.
* **Circuit breaker.** N consecutive transport failures open the circuit for a
  cooldown; calls fail fast as `RedditCircuitOpen` instead of hammering a degraded
  API. This is the "fail safely when Reddit denies access" requirement.
* **Caching.** `response_cache` (Postgres, TTL) for subreddit metadata (1 h) and
  search results (configurable). Never indefinite.

Every call — success or failure — writes an `api_requests` row: endpoint, latency,
status, retry count, response size. That table *is* the API-efficiency dashboard.

---

## 6. Job lifecycle

`PENDING → RUNNING → COMPLETED | FAILED | CANCELLED`, with `PAUSED` reachable from
`RUNNING`/`PENDING` and resumable back to `PENDING`.

Workers claim jobs with

```sql
SELECT … FROM ingestion_jobs
 WHERE status = 'PENDING' AND (run_after IS NULL OR run_after <= now())
 ORDER BY created_at
 FOR UPDATE SKIP LOCKED LIMIT 1
```

which gives safe multi-worker execution with zero extra infrastructure. A worker
that dies mid-job leaves `RUNNING` + a stale heartbeat; the scheduler's reaper
returns it to `PENDING` after `JOB_STALE_SECONDS`, and the checkpoint makes the
retry cheap.

**Idempotency.** `idempotency_key = sha256(job_type | sorted(subreddits) |
sorted(keywords) | start | end | sort | include_comments)` with a unique index.
Re-submitting an identical spec returns the existing job (HTTP 200 + `deduplicated:
true`) instead of creating a second one. Even if it did run twice, the
`ON CONFLICT` upserts make the result identical.

**Scheduling** is a thin adapter (`ingestion/scheduler.py`). APScheduler is the
default; `cli worker run-once` covers cron, GitHub Actions and serverless
schedulers. Ingestion logic knows nothing about which one is in use — swapping the
scheduler touches one file.

---

## 7. Deletion, retention, exports

* **Deleted/removed.** `author == '[deleted]'`, `selftext/body in ('[deleted]',
  '[removed]')`, or `removed_by_category` set → `deleted` / `removed` flags. The
  `REFRESH` job type re-checks known ids in bulk via `/api/info` (100 ids per
  request) and updates state, so a post deleted after collection stops looking live.
  Upserts never overwrite a populated body with a `[deleted]` tombstone.
* **Retention.** `RAW_DATA_RETENTION_DAYS` hard-deletes raw rows;
  `POST_RETENTION_DAYS` / `COMMENT_RETENTION_DAYS` default to `null` (keep
  forever) and, when set, *soft*-delete via `purged_at`. Normalized data is never
  hard-deleted by the scheduler.
* **Exports** stream. `yield_per` server-side cursors → chunked CSV/JSON/JSONL
  writer, or row-group-at-a-time Parquet. Memory is bounded by
  `EXPORT_CHUNK_SIZE`, not by result-set size. Exports over
  `EXPORT_SYNC_MAX_ROWS` become async `export_jobs` with a download endpoint.

---

## 8. Cost strategy

| Lever | Effect |
|---|---|
| Checkpoints + early-stop | requests scale with *new* posts, not total posts |
| Comments opt-in, and only for posts whose `num_comments` changed | usually the largest single API saving |
| `/api/info` batch refresh (100 ids/request) | 100× fewer requests than per-post |
| TTL cache for subreddit metadata | one request per subreddit per hour |
| Postgres-as-queue/cache | removes a Redis line item entirely |
| Batch upserts (100–500/txn) | fewer round trips, less WAL |
| Scheduled runs, not a hot loop | compute billed in seconds, not hours |
| Raw retention off by default | storage stays near-linear in normalized rows |

Reference deployments and monthly numbers are in `README.md` §Cost.

**When to add Redis/Celery:** only when a measured need appears — >5 workers
contending on the queue, or sub-second cache reads becoming the bottleneck. At the
volumes this system targets (tens of subreddits, minutes-scale cadence), Postgres
is faster to operate and cheaper to run.

---

## 9. Observability

Structured JSON logs (`structlog`) with `job_id` bound to the context for the whole
run, plus a redaction processor for secrets. Metrics live in Postgres and surface at
`GET /metrics` (JSON) — counters derived from `api_requests`, `ingestion_jobs` and
row counts. No Prometheus/Grafana until there is something to point at them.

---

## 10. Explicit non-goals

No CAPTCHA handling, no proxy or account rotation, no browser automation, no
rate-limit evasion, no unofficial history endpoints, and no LLM anywhere in the
ingestion path. Semantic enrichment, if ever needed, reads from Postgres as a
separate downstream pipeline (see README §Optional AI layer).
