#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

# Supplied services must both be disposable integration fixtures.
if [[ -n "${STRATA_TEST_POSTGRES_DSN:-}" || -n "${STRATA_TEST_S3_ENDPOINT:-}" ]]; then
  : "${STRATA_TEST_POSTGRES_DSN:?set both integration service variables}"
  : "${STRATA_TEST_S3_ENDPOINT:?set both integration service variables}"
else
  command -v docker >/dev/null
  command -v curl >/dev/null
  compose=(docker compose -p strata-integration -f examples/services/compose.yaml)
  cleanup() { "${compose[@]}" down --volumes; }
  trap cleanup EXIT
  "${compose[@]}" up -d --wait --wait-timeout 120
  export STRATA_TEST_POSTGRES_DSN='host=127.0.0.1 port=55439 user=postgres password=strata-test-only dbname=strata_test sslmode=disable'
  export STRATA_TEST_S3_ENDPOINT='http://127.0.0.1:58333'
  ready=false
  for ((attempt=0; attempt<60; attempt++)); do
    if curl --silent --max-time 2 --output /dev/null "$STRATA_TEST_S3_ENDPOINT/"; then
      ready=true
      break
    fi
    sleep 1
  done
  if [[ "$ready" != true ]]; then
    "${compose[@]}" logs
    echo 'S3 integration fixture did not become ready' >&2
    exit 1
  fi
fi

export STRATA_REQUIRE_INTEGRATION=1
"${GO:-go}" test -race -count=1 ./...
