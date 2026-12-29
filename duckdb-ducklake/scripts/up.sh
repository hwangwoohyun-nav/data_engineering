#!/usr/bin/env bash
# PostgreSQL + Iceberg REST 카탈로그를 띄운다. 웨어하우스 디렉터리를 먼저 만들어(777) 컨테이너의 uid 1000 이 쓸 수 있게 한다.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p .duckdb-ducklake/iceberg-wh
chmod 777 .duckdb-ducklake/iceberg-wh
exec docker compose up -d --wait "$@"
