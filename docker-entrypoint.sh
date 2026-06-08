#!/bin/sh
# Wait for required backing services before starting the app.
#
# Why this exists:
#   docker-compose's `depends_on: condition: service_healthy` is ONLY honored by
#   `docker compose up`. After a host reboot or Docker daemon restart, the
#   `restart: unless-stopped` policy relaunches every container at once with NO
#   ordering. Without this guard, web/scheduler/worker would run
#   `alembic upgrade head` against an unready Postgres, exit 1 immediately, and be
#   restarted in a tight loop (a crash storm that leaks netns/veth and can wedge the
#   Docker daemon). Blocking here turns that storm into a harmless wait.
set -e

wait_for() {
    host="$1"; port="$2"; name="$3"
    attempt=0
    until python -c "import socket; socket.create_connection(('$host', $port), 3).close()" 2>/dev/null; do
        attempt=$((attempt + 1))
        echo "[entrypoint] waiting for $name at $host:$port (attempt $attempt)..."
        sleep 2
    done
    echo "[entrypoint] $name is reachable."
}

wait_for "${POSTGRES_HOST:-postgres}" "${POSTGRES_PORT:-5432}" postgres
wait_for "${REDIS_HOST:-redis}" "${REDIS_PORT:-6379}" redis

exec "$@"
