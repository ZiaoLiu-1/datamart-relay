#!/bin/sh
# Local lab only. Never inherit client credentials, external endpoints or a
# remote Docker context. Both the Go test and sampler also restrict their dials.
set -eu
cd "$(dirname "$0")/.."
unset KAFKA_BOOTSTRAP KAFKA_KEY KAFKA_SECRET RELAY_DATA BENCH_SMOKE
unset DOCKER_CONTEXT DOCKER_TLS_VERIFY DOCKER_CERT_PATH COMPOSE_FILE COMPOSE_PROFILES
export RELAY_TEST_BROKERS=127.0.0.1:19092 GOMAXPROCS=4
export COMPOSE_DISABLE_ENV_FILE=1
if [ -S /var/run/docker.sock ]; then
    export DOCKER_HOST=unix:///var/run/docker.sock
elif [ -S "$HOME/.docker/run/docker.sock" ]; then
    export DOCKER_HOST="unix://$HOME/.docker/run/docker.sock"
else
    echo "Start a local Docker engine first." >&2
    exit 1
fi
if [ "$(uname)" = Darwin ]; then
    exec caffeinate -i python3 scripts/bench.py "$@"
fi
exec python3 scripts/bench.py "$@"
