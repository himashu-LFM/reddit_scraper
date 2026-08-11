"""Metrics, cleanup, and a minimal operator dashboard."""

from __future__ import annotations

from fastapi import APIRouter, Query
from fastapi.responses import HTMLResponse

from app.api.dependencies import AuthDep, SessionDep
from app.core.config import settings
from app.database.repositories import observability as obs_repo
from app.ingestion.retention import run_cleanup
from app.services import query_service

router = APIRouter(tags=["admin"])


@router.get("/metrics", summary="Operational metrics")
async def metrics(
    session: SessionDep,
    _principal: AuthDep,
    window_hours: int = Query(default=24, ge=1, le=720),
) -> dict:
    """Counters derived from `api_requests` and `ingestion_jobs`.

    JSON rather than Prometheus text on purpose: at this scale application logs
    plus these numbers are enough, and a metrics stack would add cost without
    adding an answer to any question this does not already answer.
    """
    return await obs_repo.collect_metrics(session, window_hours)


@router.get("/metrics/subreddits", summary="Per-subreddit collection summary")
async def subreddit_metrics(session: SessionDep, _principal: AuthDep) -> list[dict]:
    return await query_service.subreddit_stats(session)


@router.post("/admin/cleanup", summary="Run the retention sweep now")
async def cleanup(
    _principal: AuthDep,
    dry_run: bool = Query(default=False, description="Report what would be removed."),
) -> dict:
    """Applies RAW_DATA_RETENTION_DAYS and friends.

    Posts and comments are only ever soft-deleted; raw responses, API request logs
    and expired cache entries are hard-deleted.
    """
    return await run_cleanup(settings, dry_run=dry_run)


DASHBOARD_HTML = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8"/>
<meta name="viewport" content="width=device-width, initial-scale=1"/>
<title>Reddit Ingestion — Dashboard</title>
<style>
  :root { color-scheme: light dark; --fg:#111; --muted:#666; --bg:#fff; --card:#f6f7f9;
          --line:#e3e5e8; --ok:#0a7d32; --warn:#a35c00; --err:#b3261e; }
  @media (prefers-color-scheme: dark) {
    :root { --fg:#e8e8ea; --muted:#9a9aa2; --bg:#111214; --card:#1a1c20; --line:#2a2d33;
            --ok:#4ade80; --warn:#fbbf24; --err:#f87171; }
  }
  body { margin:0; padding:24px; background:var(--bg); color:var(--fg);
         font:14px/1.5 ui-sans-serif,system-ui,-apple-system,Segoe UI,sans-serif; }
  h1 { font-size:18px; margin:0 0 4px; } h2 { font-size:14px; margin:24px 0 8px; }
  .sub { color:var(--muted); margin-bottom:20px; }
  .grid { display:grid; gap:12px; grid-template-columns:repeat(auto-fill,minmax(170px,1fr)); }
  .card { background:var(--card); border:1px solid var(--line); border-radius:8px; padding:12px 14px; }
  .k { color:var(--muted); font-size:11px; text-transform:uppercase; letter-spacing:.04em; }
  .v { font-size:22px; font-variant-numeric:tabular-nums; margin-top:2px; }
  table { border-collapse:collapse; width:100%; font-variant-numeric:tabular-nums; }
  th,td { text-align:left; padding:6px 10px; border-bottom:1px solid var(--line); }
  th { color:var(--muted); font-weight:500; font-size:11px; text-transform:uppercase; }
  .err { color:var(--err); } .ok { color:var(--ok); } .warn { color:var(--warn); }
  .note { color:var(--muted); font-size:12px; margin-top:20px; }
  input { background:var(--card); color:var(--fg); border:1px solid var(--line);
          border-radius:6px; padding:6px 8px; width:280px; }
</style>
</head>
<body>
<h1>Reddit Ingestion</h1>
<div class="sub">Live view of jobs, collection volume and API efficiency.</div>
<div id="auth"></div>
<div id="content">Loading…</div>
<div class="note">
  Auto-refreshes every 15s. Historical coverage caveats appear on individual jobs
  under <code>notes.coverage</code>.
</div>
<script>
const qs = new URLSearchParams(location.search);
let key = qs.get('key') || sessionStorage.getItem('apiKey') || '';
if (key) sessionStorage.setItem('apiKey', key);

document.getElementById('auth').innerHTML = key ? '' :
  '<p>API key (if authentication is enabled): <input id="k" placeholder="X-API-Key"/></p>';
const input = document.getElementById('k');
if (input) input.addEventListener('change', e => {
  sessionStorage.setItem('apiKey', e.target.value); location.reload();
});

const headers = () => key ? {'X-API-Key': key} : {};
const n = v => v === null || v === undefined ? '—' : Number(v).toLocaleString();

function card(label, value, cls) {
  return `<div class="card"><div class="k">${label}</div>
          <div class="v ${cls||''}">${value}</div></div>`;
}

async function load() {
  try {
    const [m, jobsRes, subs] = await Promise.all([
      fetch('metrics', {headers: headers()}).then(r => r.json()),
      fetch('jobs?limit=15', {headers: headers()}).then(r => r.json()),
      fetch('metrics/subreddits', {headers: headers()}).then(r => r.json()),
    ]);

    const cards = [
      card('Posts stored', n(m.posts_stored)),
      card('Comments stored', n(m.comments_stored)),
      card('Jobs running', n(m.ingestion_jobs_running)),
      card('Jobs pending', n(m.ingestion_jobs_pending)),
      card('Jobs failed', n(m.ingestion_jobs_failed), m.ingestion_jobs_failed ? 'err' : 'ok'),
      card('API requests (24h)', n(m.reddit_requests_total)),
      card('Requests failed', n(m.reddit_requests_failed), m.reddit_requests_failed ? 'warn' : 'ok'),
      card('Rate-limit hits', n(m.reddit_rate_limit_hits), m.reddit_rate_limit_hits ? 'warn' : 'ok'),
      card('Latency p95', m.reddit_api_latency_p95_ms ? m.reddit_api_latency_p95_ms + ' ms' : '—'),
      card('Last sync', m.last_successful_sync ? new Date(m.last_successful_sync).toLocaleString() : '—'),
    ].join('');

    const jobRows = (jobsRes.items || []).map(j => `<tr>
      <td><code>${j.job_id.slice(0,8)}</code></td>
      <td>${j.job_type.replace('SUBREDDIT_','')}</td>
      <td class="${j.status==='FAILED'?'err':j.status==='COMPLETED'?'ok':''}">${j.status}</td>
      <td>${(j.subreddits||j.keywords||[]).join(', ') || '—'}</td>
      <td>${n(j.counters.posts_fetched)}</td>
      <td>${n(j.counters.posts_inserted)}</td>
      <td>${n(j.counters.duplicates)}</td>
      <td>${n(j.counters.comments_fetched)}</td>
      <td class="${j.counters.errors?'err':''}">${n(j.counters.errors)}</td>
      <td>${j.last_error ? '<span class="warn">'+j.last_error.slice(0,40)+'</span>' : ''}</td>
    </tr>`).join('');

    const subRows = (subs || []).slice(0, 15).map(s => `<tr>
      <td>r/${s.subreddit}</td><td>${n(s.posts)}</td>
      <td>${s.newest_post_utc ? new Date(s.newest_post_utc).toLocaleString() : '—'}</td>
      <td>${s.last_synced_at ? new Date(s.last_synced_at).toLocaleString() : '—'}</td>
    </tr>`).join('');

    document.getElementById('content').innerHTML = `
      <div class="grid">${cards}</div>
      <h2>Recent jobs</h2>
      <table><thead><tr><th>ID</th><th>Type</th><th>Status</th><th>Targets</th>
      <th>Fetched</th><th>Inserted</th><th>Dupes</th><th>Comments</th><th>Errors</th><th>Note</th>
      </tr></thead><tbody>${jobRows || '<tr><td colspan="10">No jobs yet.</td></tr>'}</tbody></table>
      <h2>Subreddits</h2>
      <table><thead><tr><th>Subreddit</th><th>Posts</th><th>Newest post</th><th>Last synced</th>
      </tr></thead><tbody>${subRows || '<tr><td colspan="4">Nothing collected yet.</td></tr>'}</tbody></table>`;
  } catch (e) {
    document.getElementById('content').innerHTML =
      '<p class="err">Could not load metrics: ' + e + '. If authentication is enabled, supply an API key.</p>';
  }
}
load();
setInterval(load, 15000);
</script>
</body>
</html>
"""


@router.get(
    "/dashboard",
    response_class=HTMLResponse,
    include_in_schema=False,
    summary="Minimal operator dashboard",
)
async def dashboard() -> HTMLResponse:
    """A single self-contained page — no build step, no Node, no frontend deploy.

    The page itself is public; every number on it comes from the authenticated
    endpoints above, so an unauthorized viewer sees an empty shell.
    """
    return HTMLResponse(DASHBOARD_HTML)
