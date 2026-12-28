#!/bin/bash
# 공식 이미지의 initdb 직후 한 번 실행된다 (PGDATA 가 비어 있을 때만).
# - 복제 전용 역할 replicator (11장 pg_basebackup/스트리밍, 12장 논리 복제 구독 연결)
# - pg_hba 에 replication 가상 DB 접속 허용 (initdb 기본은 localhost 만)
set -euo pipefail
psql -v ON_ERROR_STOP=1 --username postgres <<SQL
CREATE ROLE replicator WITH REPLICATION LOGIN PASSWORD '${LEARN_PG_REPL_PASSWORD}';
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
SQL
echo "host replication all all scram-sha-256" >> "$PGDATA/pg_hba.conf"
mkdir -p /var/lib/postgresql/archive      # archive_command 의 목적지 (postgres 소유)
