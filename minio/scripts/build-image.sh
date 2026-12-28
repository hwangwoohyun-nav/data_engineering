#!/usr/bin/env bash
# 커뮤니티 에디션 마지막 릴리스를 소스에서 빌드해 learn-minio:<RELEASE> 이미지를 만든다 (처음 한 번, 5~10분).
#   scripts/build-image.sh            # 이미지가 없을 때만 빌드
#   FORCE=1 scripts/build-image.sh    # 다시 빌드
set -euo pipefail
cd "$(dirname "$0")/.."
MINIO_RELEASE=${MINIO_RELEASE:-RELEASE.2025-10-15T17-29-55Z}
MC_RELEASE=${MC_RELEASE:-RELEASE.2025-08-13T08-35-41Z}
IMAGE="learn-minio:${MINIO_RELEASE}"
if [ -z "${FORCE:-}" ] && docker image inspect "$IMAGE" >/dev/null 2>&1; then
  echo "already built: $IMAGE"; exit 0
fi
docker build --build-arg MINIO_RELEASE="$MINIO_RELEASE" --build-arg MC_RELEASE="$MC_RELEASE" -t "$IMAGE" -t learn-minio:latest .
docker run --rm "$IMAGE" --version
