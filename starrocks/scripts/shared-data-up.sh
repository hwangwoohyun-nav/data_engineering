#!/usr/bin/env bash
# 14장 shared-data 컨테이너 띄우기. docker-compose.shared-data.yml 의 바인드 마운트 디렉터리를 미리 만들고,
# FE 의 BDB JE 가 inotify 인스턴스를 잡지 않도록 je.properties 를 넣는다
# (호스트의 root inotify 인스턴스 한도 fs.inotify.max_user_instances=128 을 다른 컨테이너들이 다 써서 FE 가 "User limit of inotify instances reached" 로 죽는다).
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p .starrocks/sd-fe-meta/bdb .starrocks/sd-be-storage
[ -f .starrocks/sd-fe-meta/bdb/je.properties ] || printf 'je.log.detectFileDelete=false\n' > .starrocks/sd-fe-meta/bdb/je.properties
exec docker compose -f docker-compose.shared-data.yml up -d --wait "$@"
