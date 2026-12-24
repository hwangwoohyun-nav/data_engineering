#!/usr/bin/env bash
# 12장(--profile secure) 용 산출물을 .presto/secure/ (gitignore) 에 만든다:
#   presto_keystore.jks  — HTTPS 용 자체 서명 keystore (CN=localhost, SAN=127.0.0.1)
#   password.db          — 비밀번호 파일 (PBKDF2: iterations:salt_hex:hash_hex)
#   rules.json           — etc/secure-coordinator/rules.json 의 복사본 (테스트가 고쳐 보며 refresh 를 확인한다)
# 비밀번호는 .env 의 LEARN_PRESTO_ALICE_PASSWORD / LEARN_PRESTO_BOB_PASSWORD / LEARN_PRESTO_KEYSTORE_PASSWORD 에서 읽는다.
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; . ./.env; set +a
mkdir -p .presto/secure
if [ ! -s .presto/secure/presto_keystore.jks ]; then
  keytool -genkeypair -alias presto -keyalg RSA -keysize 2048 -validity 3650 \
    -dname "CN=localhost, OU=learn, O=learn" -ext "SAN=DNS:localhost,DNS:presto-secure,IP:127.0.0.1" \
    -keystore .presto/secure/presto_keystore.jks -storepass "$LEARN_PRESTO_KEYSTORE_PASSWORD" -keypass "$LEARN_PRESTO_KEYSTORE_PASSWORD" >/dev/null 2>&1
  keytool -exportcert -rfc -alias presto -keystore .presto/secure/presto_keystore.jks -storepass "$LEARN_PRESTO_KEYSTORE_PASSWORD" > .presto/secure/presto.crt 2>/dev/null
fi
python3 - <<'PY'
import hashlib, os, secrets
users = {"alice": os.environ["LEARN_PRESTO_ALICE_PASSWORD"], "bob": os.environ["LEARN_PRESTO_BOB_PASSWORD"]}
lines = []
for user, pw in users.items():
    salt = secrets.token_bytes(16); iterations = 10000
    dk = hashlib.pbkdf2_hmac("sha256", pw.encode(), salt, iterations, dklen=32)
    lines.append(f"{user}:{iterations}:{salt.hex()}:{dk.hex()}")
open(".presto/secure/password.db", "w").write("\n".join(lines) + "\n")
print("password.db users:", ", ".join(users))
PY
cp -n etc/secure-coordinator/rules.json .presto/secure/rules.json 2>/dev/null || true
ls -la .presto/secure
