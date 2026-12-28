#!/usr/bin/env bash
# 바인드 마운트 디렉터리를 호스트 uid 로 만들고 compose 를 띄운다. 인자는 docker compose 에 그대로 넘긴다 (예: --profile cluster).
#   scripts/up.sh                  # 단일 노드
#   scripts/up.sh --profile ec     # + 4 드라이브 노드
set -euo pipefail
cd "$(dirname "$0")/.."
scripts/build-image.sh
mkdir -p .minio/data .minio/site2 .minio/tls-data .minio/ec/d{1..4} .minio/cluster/n{1..4}d{1..2}
case " $* " in *" tls "*) scripts/make-certs.sh ;; esac
export LEARN_MINIO_UID=$(id -u) LEARN_MINIO_GID=$(id -g)
docker compose "$@" up -d --wait
