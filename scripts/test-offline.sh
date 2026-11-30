#!/bin/sh
# Dedicated PostgreSQL with a private Unix socket and no network interface.
set -eu
root=$(pwd)
tmpdir=$(mktemp -d)
cid=
cleanup() {
    if [ -n "$cid" ]; then docker rm -fv "$cid" >/dev/null || return 1; fi
    rm -rf "$tmpdir"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
mkdir "$tmpdir/socket"
chmod 777 "$tmpdir/socket"
cid=$(docker run -d --pull=never --network=none \
    --mount "type=bind,source=$tmpdir/socket,target=/socket" \
    -e PGHOST=/socket -e POSTGRES_HOST_AUTH_METHOD=trust -e POSTGRES_DB=finagent \
    postgres:17.6-bookworm@sha256:f3bd19c606e442c3d7bdfa8002e03fe260a1023351e0ea4598032022b68dd6e3 \
    -c listen_addresses='' -c unix_socket_directories=/var/run/postgresql,/socket)
count=0
until docker exec "$cid" sh -ec 'test "$(cat /proc/1/comm)" = postgres && pg_isready -q -U postgres -d finagent' >/dev/null 2>&1; do
    if [ "$(docker inspect -f '{{.State.Running}}' "$cid")" != true ]; then docker logs --tail 12 "$cid"; exit 1; fi
    count=$((count+1))
    if [ "$count" -ge 60 ]; then docker logs --tail 12 "$cid"; exit 1; fi
    sleep 1
done
docker exec "$cid" createdb -U postgres fixture_exchange
docker exec -i "$cid" psql -X -q -v ON_ERROR_STOP=1 -U postgres -d fixture_exchange < internal/testutil/fakebroker/schema.sql
# Use the exact server-matched PostgreSQL clients for real backups. Only the temporary fixture socket is reachable.
mkdir "$tmpdir/tools"
for tool in pg_dump pg_restore; do
    printf '#!/bin/sh\nexec docker exec -i -e PGHOST=/socket -e PGUSER -e PGDATABASE -e PGPORT -e PGSSLMODE %s %s "$@"\n' "$cid" "$tool" > "$tmpdir/tools/$tool"
    chmod 700 "$tmpdir/tools/$tool"
done
export PATH="$tmpdir/tools:$PATH"
export FIN_FAKE_BROKER_DATABASE_URL="host=$tmpdir/socket dbname=fixture_exchange user=postgres sslmode=disable"
export FIN_TEST_DATABASE_URL="host=$tmpdir/socket dbname=finagent user=postgres sslmode=disable"
export FIN_DATABASE_URL="$FIN_TEST_DATABASE_URL"
export GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off
if [ "$#" -gt 0 ]; then
    python3 scripts/go-tests.py -tags=integration "$@" ./integration
    exit 0
fi
python3 scripts/go-tests.py -tags=integration ./integration
python3 scripts/restart-probe.py "$root" "$tmpdir"
