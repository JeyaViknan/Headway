#!/bin/sh
# Rolling deploy of a new Headway version, with traffic flowing and no lost events.
#
#   deploy/rollout.sh v2
#
# 1. Build the new image and run migrations. Migrations only ever add (new tables,
#    columns, indexes), so workers still on the old version keep working.
# 2. Replace the workers one at a time. Compose sends SIGTERM; the worker drains: it stops
#    taking work, lets in-flight deliveries finish (or abandons them at DRAIN_TIMEOUT so
#    they are sent again, with the same delivery id), records their results, releases its
#    endpoints and exits well inside stop_grace_period. The other worker takes those
#    endpoints over at exactly the recorded positions. The new container must be healthy
#    before the next one is touched.
# 3. Replace the API last. Producers retry with the same idempotency keys, so a request
#    that fails while it restarts is neither lost nor duplicated.
set -eu
VERSION=${1:?usage: deploy/rollout.sh VERSION}
COMPOSE=${COMPOSE:-docker compose}
export HEADWAY_VERSION="$VERSION"

echo "==> building headway:$VERSION"
$COMPOSE build migrate
echo "==> migrating"
$COMPOSE run --rm migrate
for svc in worker-1 worker-2 api; do
  echo "==> replacing $svc"
  $COMPOSE up -d --no-deps --wait "$svc"
done
echo "==> rolled out headway:$VERSION"
