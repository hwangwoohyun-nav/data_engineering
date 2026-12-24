#!/usr/bin/env bash
# 바인드 마운트 디렉터리를 만들고(컨테이너의 hadoop 유저 uid 1001 이 쓰도록 777) 클러스터를 띄운다.
set -euo pipefail
cd "$(dirname "$0")/.."
for d in namenode datanode1 datanode2 datanode3 nodemanager1 nodemanager2 rustfs; do
  mkdir -p ".hadoop/$d" && chmod 777 ".hadoop/$d"
done
touch .hadoop/namenode/dfs.exclude   # decommission 제외 목록 (13장), 비어 있으면 아무 효과 없다
docker compose up -d --wait "$@"
