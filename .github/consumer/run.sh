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

# The README and the consumer come from this checkout, so it must match the commit too.
if [[ -n "$(git status --porcelain)" ]]; then
    echo "the checkout has uncommitted or untracked files; test a clean release commit" >&2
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

# The archive must be the one built from this commit: the exact version (other versions may sit
# beside it) and the recorded commit, checked before anything is extracted.
pkgid=$(cargo pkgid -p pg_task_scheduler)
version=${pkgid##*[#@]}
commit=$(git rev-parse HEAD)
archive=$(python3 .github/consumer/archive.py target/package "$version" "$commit")
echo "testing $archive from commit $commit"
tar -xzf "$archive" -C "$work"
packaged="$work/pg_task_scheduler-$version"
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
