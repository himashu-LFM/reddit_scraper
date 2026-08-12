#!/usr/bin/env python3
"""Tiny web UI for the no-auth Reddit post scraper.

Paste a Reddit post link in the box, hit Scrape, and see the post body and all
comments. No API key, no credentials, no login — it uses the public RSS feed via
the logic in scrape_post_noauth.py.

Run it:
    cd reddit_scraper
    python web_ui.py

then open http://localhost:8000 in your browser.  (Use --port to change the port.)

Only dependency: requests (already used by the scraper). Everything else is stdlib.
"""

from __future__ import annotations

import argparse
import json
import webbrowser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

# Reuse the exact scraping logic that was already tested.
from scrape_post_noauth import extract_post_url, scrape

PAGE = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Reddit Post Scraper</title>
<style>
  :root { color-scheme: light dark; }
  * { box-sizing: border-box; }
  body { font-family: -apple-system, Segoe UI, Roboto, Helvetica, Arial, sans-serif;
         max-width: 860px; margin: 0 auto; padding: 24px; line-height: 1.5; }
  h1 { font-size: 1.4rem; margin: 0 0 4px; }
  .sub { color: #888; margin: 0 0 20px; font-size: .9rem; }
  form { display: flex; gap: 8px; margin-bottom: 8px; }
  input[type=text] { flex: 1; padding: 10px 12px; font-size: 1rem; border: 1px solid #8888;
                     border-radius: 8px; background: transparent; color: inherit; }
  button { padding: 10px 18px; font-size: 1rem; border: 0; border-radius: 8px;
           background: #ff4500; color: #fff; cursor: pointer; }
  button:disabled { opacity: .5; cursor: default; }
  .opts { font-size: .85rem; color: #888; margin-bottom: 20px; }
  .opts label { margin-right: 12px; }
  #status { min-height: 20px; color: #888; font-size: .9rem; }
  .card { border: 1px solid #8884; border-radius: 10px; padding: 16px; margin: 14px 0; }
  .post h2 { margin: 0 0 6px; font-size: 1.2rem; }
  .meta { color: #888; font-size: .85rem; margin-bottom: 10px; }
  .body { white-space: pre-wrap; }
  .cmt { border-left: 3px solid #ff450066; padding: 6px 0 6px 12px; margin: 10px 0; }
  .cmt .who { font-weight: 600; font-size: .9rem; }
  .cmt .body { white-space: pre-wrap; margin-top: 2px; }
  .count { font-weight: 600; margin: 18px 0 4px; }
  .err { color: #d33; }
  .row { display: flex; gap: 10px; align-items: center; flex-wrap: wrap; }
  a.dl { font-size: .85rem; }
</style>
</head>
<body>
  <h1>Reddit Post Scraper</h1>
  <p class="sub">Paste a Reddit post link. No login, no API key.</p>

  <form id="f">
    <input type="text" id="url" placeholder="https://www.reddit.com/r/.../comments/..." autofocus>
    <button id="go" type="submit">Scrape</button>
  </form>
  <div class="opts">
    <label>Sort:
      <select id="sort">
        <option value="top">top</option>
        <option value="new">new</option>
        <option value="best">best</option>
        <option value="old">old</option>
        <option value="controversial">controversial</option>
      </select>
    </label>
  </div>

  <div id="status"></div>
  <div id="out"></div>

<script>
const f = document.getElementById('f');
const out = document.getElementById('out');
const status = document.getElementById('status');
const go = document.getElementById('go');
let last = null;

function esc(s){ return (s||'').replace(/[&<>]/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;'}[c])); }

f.addEventListener('submit', async (e) => {
  e.preventDefault();
  const url = document.getElementById('url').value.trim();
  const sort = document.getElementById('sort').value;
  if (!url) return;
  out.innerHTML = '';
  status.textContent = 'Scraping…';
  go.disabled = true;
  try {
    const r = await fetch('/api/scrape?url=' + encodeURIComponent(url) + '&sort=' + sort);
    const data = await r.json();
    if (!r.ok || data.error) { status.innerHTML = '<span class="err">' + esc(data.error || 'Failed') + '</span>'; return; }
    last = data;
    render(data);
    status.textContent = '';
  } catch (err) {
    status.innerHTML = '<span class="err">' + esc(String(err)) + '</span>';
  } finally {
    go.disabled = false;
  }
});

function render(d){
  const p = d.post;
  let h = '<div class="card post">';
  h += '<h2>' + esc(p.title) + '</h2>';
  h += '<div class="meta">r/' + esc(p.subreddit) + ' · u/' + esc(p.author) +
       ' · <a href="' + esc(p.url) + '" target="_blank">open on reddit</a></div>';
  h += '<div class="body">' + esc(p.selftext || '(no text body — link/image post)') + '</div>';
  h += '</div>';
  h += '<div class="row"><div class="count">' + d.comments_collected + ' comments</div>';
  h += '<a class="dl" href="#" id="dljson">download JSON</a></div>';
  for (const c of d.comments) {
    h += '<div class="cmt"><div class="who">u/' + esc(c.author) + '</div>' +
         '<div class="body">' + esc(c.body) + '</div></div>';
  }
  out.innerHTML = h;
  document.getElementById('dljson').addEventListener('click', (e) => {
    e.preventDefault();
    const blob = new Blob([JSON.stringify(last, null, 2)], {type:'application/json'});
    const a = document.createElement('a');
    a.href = URL.createObjectURL(blob);
    a.download = (p.id || 'post') + '.json';
    a.click();
  });
}
</script>
</body>
</html>
"""


class Handler(BaseHTTPRequestHandler):
    def _send(self, code: int, body: bytes, content_type: str) -> None:
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:  # noqa: N802 (stdlib naming)
        parsed = urlparse(self.path)
        if parsed.path in ("/", "/index.html"):
            self._send(200, PAGE.encode("utf-8"), "text/html; charset=utf-8")
            return
        if parsed.path == "/api/scrape":
            params = parse_qs(parsed.query)
            url = (params.get("url") or [""])[0]
            sort = (params.get("sort") or ["top"])[0]
            if not url:
                self._send(400, json.dumps({"error": "no url provided"}).encode(), "application/json")
                return
            try:
                result = scrape(extract_post_url(url), sort, 100)
                body = json.dumps(result, ensure_ascii=False).encode("utf-8")
                self._send(200, body, "application/json; charset=utf-8")
            except SystemExit as exc:  # scraper uses sys.exit for user-facing errors
                self._send(400, json.dumps({"error": str(exc)}).encode(), "application/json")
            except Exception as exc:  # noqa: BLE001
                self._send(500, json.dumps({"error": f"{type(exc).__name__}: {exc}"}).encode(), "application/json")
            return
        self._send(404, b'{"error":"not found"}', "application/json")

    def log_message(self, *_args) -> None:  # quiet the default per-request logging
        pass


def main() -> None:
    parser = argparse.ArgumentParser(description="Web UI for the no-auth Reddit post scraper.")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--no-browser", action="store_true", help="Don't auto-open the browser.")
    args = parser.parse_args()

    server = ThreadingHTTPServer((args.host, args.port), Handler)
    url = f"http://{args.host}:{args.port}"
    print(f"Reddit Post Scraper UI running at {url}")
    print("Paste a post link in the browser. Press Ctrl+C to stop.")
    if not args.no_browser:
        try:
            webbrowser.open(url)
        except Exception:
            pass
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nStopped.")
        server.shutdown()


if __name__ == "__main__":
    main()
