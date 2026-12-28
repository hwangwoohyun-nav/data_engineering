#!/usr/bin/env bash
# 08장 TLS 노드(profile tls) 용 자체 서명 인증서를 .minio/certs/ 에 만든다 (public.crt / private.key, SAN: localhost,127.0.0.1,minio-tls).
# MinIO 는 --certs-dir 에 이 두 파일이 있으면 HTTPS 로 뜬다 (환경 변수 MINIO_CERTS_DIR 는 안 먹고, CAs/ 하위 디렉터리를 만들 수 있어야 한다). SSE-C 는 TLS 연결에서만 허용된다.
set -euo pipefail
cd "$(dirname "$0")/.."
dir=.minio/certs
if [ -f "$dir/public.crt" ] && [ -f "$dir/private.key" ]; then echo "already: $dir"; exit 0; fi
mkdir -p "$dir/CAs"
openssl req -x509 -newkey rsa:2048 -nodes -days 3650 -subj "/CN=learn-minio-tls" \
  -addext "subjectAltName=DNS:localhost,DNS:minio-tls,IP:127.0.0.1" \
  -keyout "$dir/private.key" -out "$dir/public.crt" >/dev/null 2>&1
chmod 600 "$dir/private.key"
echo "made: $dir/public.crt $dir/private.key"
