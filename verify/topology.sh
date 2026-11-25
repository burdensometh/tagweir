
#!/bin/sh
set -eu

: "${COMPOSE_PROJECT_NAME:=tagweir-demo}"
: "${TAGWEIR_IMAGE:=$COMPOSE_PROJECT_NAME-tagweir:dev}"
: "${TAGWEIR_QUEUE:=tagweir.events}"
export COMPOSE_PROJECT_NAME TAGWEIR_IMAGE TAGWEIR_QUEUE

root="$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)"
cd "$root"

compose() {
    docker compose --profile verification --profile admin "$@"
}

database_checks() {
    compose exec -T postgres psql -X -v ON_ERROR_STOP=1 -U tagweir -d tagweir < verify/check.sql
}

identity() {
    container="$(compose ps -q api)"
    test -n "$container"
    docker inspect --format '{{.Id}} {{.State.Pid}} {{.State.StartedAt}} {{.RestartCount}}' "$container"
}

start() {
    compose up -d --wait --wait-timeout 100 postgres rabbitmq
    compose run --rm --no-deps migrate
    compose up -d --wait --wait-timeout 70 api backfill publisher
}

queue_backlog() {
    count=0
    for attempt in $(seq 1 25); do
        output="$(compose exec -T rabbitmq rabbitmqctl -q list_queues name messages_ready)"
        count="$(printf '%s\n' "$output" | awk -v queue="$TAGWEIR_QUEUE" '$1==queue && $2 ~ /^[0-9]+$/ { print $2 }')"
        test -n "$count" || count=0
        if [ "$count" -gt 10 ]; then
            break
        fi
        sleep 1
    done
    printf 'Independent broker view before subscriber starts: %s ready messages in %s\n' "$count" "$TAGWEIR_QUEUE"
    test "$count" -gt 10
}

case "${1:-}" in
  verify)
    finish() {
        compose ps -a || true
        compose logs --no-color --tail 100 api backfill publisher subscriber writer-a writer-b || true
    }
    trap finish EXIT
    compose config --quiet
    compose --progress plain build checks api
    start
    before="$(identity)"
    compose run --rm --no-deps verifier /verify/public.py seed
    compose up -d writer-a writer-b
    queue_backlog
    compose up -d subscriber
    compose run --rm --no-deps verifier /verify/public.py live
    database_checks
    after="$(identity)"
    printf 'API process before %s\nAPI process after  %s\n' "$before" "$after"
    test "$before" = "$after"
    compose stop writer-a writer-b
    ;;
  up)
    compose build api
    start
    compose up -d subscriber
    ;;
  down)
    compose down --volumes --remove-orphans
    ;;
  *)
    printf 'Usage: sh verify/topology.sh verify|up|down\n' >&2
    exit 2
    ;;
esac
