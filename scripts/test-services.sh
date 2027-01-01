#!/usr/bin/env bash
# Run a command against *new* ephemeral databases, never a developer's DSN.
set -euo pipefail
if (( $# == 0 )); then
    echo "Usage: scripts/test-services.sh COMMAND [ARGS...]" >&2
    exit 2
fi
if [[ "${DOCKER_HOST:-$(docker context inspect --format '{{.Endpoints.docker.Host}}')}" != unix:* ]]; then
    echo 'Use a local Docker engine for disposable tests.' >&2
    exit 2
fi
pg=''
redis=''
cleanup() {
    if [[ -n "$redis" ]]; then docker rm -f "$redis" >/dev/null; fi
    if [[ -n "$pg" ]]; then docker rm -f "$pg" >/dev/null; fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# Bind ephemeral host ports only to loopback; use no persistent volumes.
POSTGRES_PASSWORD=$(python3 -c 'import secrets; print(secrets.token_hex(24))')
REDISCLI_AUTH=$(python3 -c 'import secrets; print(secrets.token_hex(24))')
export POSTGRES_PASSWORD REDISCLI_AUTH
pg=$(docker run --rm -d --tmpfs /var/lib/postgresql/data \
    -p 127.0.0.1::5432 -e POSTGRES_PASSWORD postgres:17-alpine)
redis=$(docker run --rm -d --tmpfs /data \
    -p 127.0.0.1::6379 -e REDISCLI_AUTH redis:8.2.9 \
    sh -c 'printf "requirepass %s\nsave \"\"\nappendonly no\n" "$REDISCLI_AUTH" | exec redis-server -')
for _ in {1..60}; do
    if docker exec "$pg" pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1 &&
        [[ $(docker exec "$redis" redis-cli PING 2>/dev/null) == PONG ]]; then
        break
    fi
    sleep 1
done
docker exec "$pg" pg_isready -h 127.0.0.1 -U postgres >/dev/null
[[ $(docker exec "$redis" redis-cli PING) == PONG ]] || exit 1
pg_host=$(docker port "$pg" 5432/tcp)
redis_host=$(docker port "$redis" 6379/tcp)
if [[ "${GITHUB_ACTIONS:-}" == true ]]; then
    echo "::add-mask::$POSTGRES_PASSWORD"
    echo "::add-mask::$REDISCLI_AUTH"
fi
export JOBLOOM_TEST_PG_DSN="postgres://postgres:$POSTGRES_PASSWORD@$pg_host/postgres?sslmode=disable"
export JOBLOOM_TEST_REDIS_URL="redis://:$REDISCLI_AUTH@$redis_host/0"
unset POSTGRES_PASSWORD REDISCLI_AUTH
export JOBLOOM_TEST_EPHEMERAL=1
root=$(cd "$(dirname "$0")/.." && pwd)
{
    echo 'BEGIN;'
    cat "$root/spec/v1/schema/postgres.sql"
    cat "$root/spec/v1/schema/postgres_0002.sql"
    cat "$root/spec/v1/schema/postgres_0003.sql"
    echo 'ROLLBACK;'
} | docker exec -i "$pg" psql -U postgres -X -q -v ON_ERROR_STOP=1
"$@"
