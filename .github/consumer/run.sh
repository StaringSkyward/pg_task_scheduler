#!/usr/bin/env bash
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
cd "$root"
: "${DATABASE_URL:?set DATABASE_URL to the smoke-test database}"
# DATABASE_URL must be query-free: the migrations select their schema via
# PGOPTIONS, but libpq gives a URL query string (?options=...) precedence over
# PGOPTIONS, so they would run outside the scratch schema, and the consumer
# appends its own ?options too.
if [[ "$DATABASE_URL" == *"?"* ]]; then
    echo "DATABASE_URL must not contain a query string; it overrides PGOPTIONS" >&2
    exit 1
fi

work=$(mktemp -d)
schema="pgts_consumer_$$"
cleanup() {
    rc=$?
    trap - EXIT
    psql "$DATABASE_URL" -c "DROP SCHEMA IF EXISTS \"$schema\" CASCADE" >/dev/null 2>&1 \
        || { echo "warning: cleanup could not drop schema $schema" >&2; (( rc )) || rc=1; }
    rm -rf "$work" \
        || { echo "warning: cleanup could not remove $work" >&2; (( rc )) || rc=1; }
    exit "$rc"
}
trap cleanup EXIT

archives=(target/package/pg_task_scheduler-*.crate)
if [[ ! -f "${archives[0]}" ]]; then
    echo "run cargo package -p pg_task_scheduler --locked first" >&2
    exit 1
fi
tar -xzf "${archives[0]}" -C "$work"
packaged="$work/$(basename "${archives[0]}" .crate)"
consumer="$work/consumer"
python3 .github/consumer/extract.py README.md "$consumer" "$packaged"
cp .github/consumer/main.rs "$consumer/src/main.rs"
if [[ -e "$consumer/Cargo.lock" ]]; then
    echo "consumer must start without a lockfile" >&2
    exit 1
fi

cargo +1.88 build --manifest-path "$consumer/Cargo.toml"

psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -c "CREATE SCHEMA \"$schema\""
for migration in 0001_create_queue_tables 0003_admin; do
    echo "applying $migration"
    PGOPTIONS="-c search_path=$schema" psql "$DATABASE_URL" \
        -v ON_ERROR_STOP=1 -f "$packaged/migrations/$migration/up.sql"
done
SCHEMA="$schema" cargo +1.88 run --manifest-path "$consumer/Cargo.toml"
