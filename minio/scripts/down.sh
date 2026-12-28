#!/usr/bin/env bash
# 모든 프로필의 컨테이너를 내리고 .minio/ 의 데이터를 지운다 (컨테이너가 호스트 uid 로 돌아 그냥 rm 된다).
set -euo pipefail
cd "$(dirname "$0")/.."
export LEARN_MINIO_UID=$(id -u) LEARN_MINIO_GID=$(id -g)
docker compose --profile '*' down -v --remove-orphans
rm -rf .minio/data .minio/site2 .minio/ec .minio/cluster
