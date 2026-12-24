#!/usr/bin/env bash
# 11장 보안 노드용 로컬 산출물(.trino/secure/, gitignore)을 만든다: 자체 서명 TLS 인증서 + bcrypt 비밀번호 파일.
# 비밀번호 인증은 HTTPS 에서만 동작하므로 인증서가 필요하다. 비밀번호는 .env 의 LEARN_TRINO_*_PASSWORD 에서 읽는다.
set -euo pipefail
here="$(cd "$(dirname "$0")/../.." && pwd)"
out="$here/.trino/secure"
mkdir -p "$out"
if [ ! -f "$out/keystore.pem" ]; then
  openssl req -x509 -newkey rsa:2048 -nodes -days 3650 -subj "/CN=localhost" \
    -addext "subjectAltName=DNS:localhost,IP:127.0.0.1" \
    -keyout "$out/key.pem" -out "$out/cert.pem" 2>/dev/null
  cat "$out/key.pem" "$out/cert.pem" > "$out/keystore.pem"   # Trino 는 키+인증서를 합친 PEM 을 keystore 로 받는다
  echo "wrote $out/keystore.pem"
fi
(cd "$here" && uv run etc/secure/make-password-db.py)
