#!/bin/bash
# standby 컨테이너 entrypoint. 데이터 디렉터리가 비어 있으면 primary 에서 pg_basebackup 으로 복제본을 만들고
# (-R: standby.signal + primary_conninfo, -C -S: 물리 replication slot 생성) 공식 entrypoint 로 넘긴다.
set -euo pipefail
PGDATA=${PGDATA:-/var/lib/postgresql/data}
if [ ! -s "$PGDATA/PG_VERSION" ]; then
  echo "standby: waiting for primary"
  until pg_isready -h postgres -U postgres -q; do sleep 1; done
  mkdir -p "$PGDATA" && chown postgres:postgres "$PGDATA" && chmod 700 "$PGDATA"
  # 이전 시도가 남긴 슬롯이 있으면 지운다 (-C 는 슬롯이 이미 있으면 실패한다)
  PGPASSWORD="$POSTGRES_PASSWORD" psql -h postgres -U postgres -qtAc \
      "SELECT pg_drop_replication_slot('standby1') FROM pg_replication_slots WHERE slot_name = 'standby1'"
  echo "standby: pg_basebackup from primary"
  PGPASSWORD="$LEARN_PG_REPL_PASSWORD" gosu postgres pg_basebackup -h postgres -U replicator -D "$PGDATA" \
      -R -C -S standby1 -X stream --checkpoint=fast
fi
exec docker-entrypoint.sh "$@"
