#!/usr/bin/env bash
# Vault 스택을 띄우고 최초 1회 init(Shamir 3/2) + unseal 한다. 인자는 docker compose 에 그대로 넘긴다 (예: --profile cluster).
#   scripts/up.sh                    단일 노드(learn-vault, 127.0.0.1:18200) + PostgreSQL
#   scripts/up.sh --profile cluster  + 3 노드 raft 클러스터(18201~18203)
# 키/루트 토큰은 .vault/init.json, 클러스터는 .vault/cluster-init.json 에 남긴다 (gitignore). 테스트가 이 파일을 읽는다.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p .vault
[ -f .env ] || cp .env.example .env
VAULT_BIN=${VAULT_BIN:-vault}

docker compose "$@" up -d --wait

init_and_unseal() {   # $1 = 주소, $2 = init.json 경로
  local addr=$1 out=$2
  export VAULT_ADDR=$addr
  if [ "$($VAULT_BIN status -format=json | python3 -c 'import sys,json; print(json.load(sys.stdin)["initialized"])')" = "False" ]; then
    $VAULT_BIN operator init -key-shares=3 -key-threshold=2 -format=json > "$out"
    echo "initialized $addr -> $out"
  fi
  [ -f "$out" ] || { echo "$addr 는 초기화됐지만 $out 이 없다. 볼륨을 지우고(docker compose down -v) 다시 띄워라" >&2; exit 1; }
  unseal_with "$addr" "$out"
}

sealed() { $VAULT_BIN status -format=json | python3 -c 'import sys,json; print(json.load(sys.stdin)["sealed"])'; }

unseal_with() {       # $1 = 주소, $2 = 키가 든 init.json. raft 합류 중인 노드는 키를 받아도 join 이 끝나기 전엔 sealed 로 남으므로 확인한다
  export VAULT_ADDR=$1
  if [ "$(sealed)" = "True" ]; then
    for k in $(python3 -c 'import sys,json; print(" ".join(json.load(open(sys.argv[1]))["unseal_keys_b64"][:2]))' "$2"); do
      $VAULT_BIN operator unseal "$k" > /dev/null
    done
    [ "$(sealed)" = "False" ] || return 1
    echo "unsealed $1"
  fi
}

init_and_unseal http://127.0.0.1:18200 .vault/init.json

if docker ps --format '{{.Names}}' | grep -q '^learn-vault-1$'; then
  init_and_unseal http://127.0.0.1:18201 .vault/cluster-init.json
  for p in 18202 18203; do
    # retry_join 이 리더에 합류할 때까지 조금 걸린다. 합류 전엔 unseal 이 거부되므로 재시도한다
    for _ in $(seq 1 30); do
      if unseal_with http://127.0.0.1:$p .vault/cluster-init.json 2>/dev/null; then break; fi
      sleep 1
    done
  done
fi
VAULT_ADDR=http://127.0.0.1:18200 $VAULT_BIN status | head -12
