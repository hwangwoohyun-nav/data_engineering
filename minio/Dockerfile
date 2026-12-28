# 학습용 MinIO 이미지: 커뮤니티 에디션의 마지막 릴리스를 소스에서 빌드한다.
#   - minio/minio 저장소는 2026-04 아카이브됐고 dl.min.io(410)/Docker Hub/quay.io 의 공식 바이너리·이미지는 모두 내려갔다.
#   - GitHub 의 태그(소스)는 남아 있으므로 공식 Makefile 과 같은 플래그로 직접 빌드한다 (AGPLv3).
#   - mc 도 마찬가지(마지막 릴리스 태그). xl-meta 는 xl.meta(객체 메타데이터) 디코더 (docs/debugging/xl-meta).
#   scripts/build-image.sh 가 `learn-minio:<RELEASE>` 태그로 빌드한다.
ARG GO_IMAGE=golang:1.24-bookworm
FROM ${GO_IMAGE} AS build
ARG MINIO_RELEASE=RELEASE.2025-10-15T17-29-55Z
ARG MC_RELEASE=RELEASE.2025-08-13T08-35-41Z
ENV CGO_ENABLED=0 GOFLAGS=-mod=mod
WORKDIR /src

# ---- minio server ----
RUN git clone --quiet --depth 1 --branch ${MINIO_RELEASE} https://github.com/minio/minio.git minio
WORKDIR /src/minio
# Makefile 의 build 타깃과 같다. gen-ldflags 는 릴리스 태그의 시각(2006-01-02T15-04-05Z)을 버전 문자열로 쓴다.
RUN set -eux; \
    ver=$(echo "${MINIO_RELEASE}" | sed -E 's/^RELEASE\.//; s/^([0-9]+-[0-9]+-[0-9]+T[0-9]+)-([0-9]+)-([0-9]+Z)$/\1:\2:\3/'); \
    ldflags=$(MINIO_RELEASE=RELEASE go run buildscripts/gen-ldflags.go "$ver"); \
    go build -tags kqueue -trimpath -ldflags "$ldflags" -o /out/minio . ; \
    go build -trimpath -o /out/xl-meta ./docs/debugging/xl-meta ; \
    /out/minio --version

# ---- mc client ----
WORKDIR /src
RUN git clone --quiet --depth 1 --branch ${MC_RELEASE} https://github.com/minio/mc.git mc
WORKDIR /src/mc
RUN set -eux; \
    ver=$(echo "${MC_RELEASE}" | sed -E 's/^RELEASE\.//; s/^([0-9]+-[0-9]+-[0-9]+T[0-9]+)-([0-9]+)-([0-9]+Z)$/\1:\2:\3/'); \
    ldflags=$(MC_RELEASE=RELEASE go run buildscripts/gen-ldflags.go "$ver"); \
    go build -tags kqueue -trimpath -ldflags "$ldflags" -o /out/mc . ; \
    /out/mc --version

FROM debian:bookworm-slim
ARG MINIO_RELEASE
ARG MC_RELEASE
LABEL learn.minio.release="${MINIO_RELEASE}" learn.mc.release="${MC_RELEASE}"
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/minio /out/mc /out/xl-meta /usr/local/bin/
ENV MC_CONFIG_DIR=/tmp/.mc
EXPOSE 9000 9001
ENTRYPOINT ["minio"]
CMD ["server", "/data", "--console-address", ":9001"]
