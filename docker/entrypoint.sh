#!/usr/bin/env bash
# One image, three roles: api | worker | cli.
set -euo pipefail

role="${1:-api}"
shift || true

wait_for_db() {
  echo "waiting for database…"
  for _ in $(seq 1 60); do
    if python -c "
import asyncio, sys
from app.database.session import check_database
sys.exit(0 if asyncio.run(check_database()) else 1)
" 2>/dev/null; then
      echo "database is up"
      return 0
    fi
    sleep 2
  done
  echo "database did not become available in time" >&2
  return 1
}

case "$role" in
  api)
    wait_for_db
    # Migrations run here rather than in a separate init container: Alembic is
    # transactional and idempotent, so a restart or a second replica is safe.
    echo "applying migrations…"
    alembic upgrade head
    # Render/Fly/Heroku inject the port to bind; default to 8000 locally.
    exec uvicorn app.main:app --host 0.0.0.0 --port "${PORT:-8000}" --proxy-headers
    ;;
  worker)
    wait_for_db
    exec python -m app.cli worker run
    ;;
  worker-once)
    wait_for_db
    exec python -m app.cli worker run-once "$@"
    ;;
  migrate)
    wait_for_db
    exec alembic upgrade head
    ;;
  cli)
    exec python -m app.cli "$@"
    ;;
  *)
    exec "$role" "$@"
    ;;
esac
