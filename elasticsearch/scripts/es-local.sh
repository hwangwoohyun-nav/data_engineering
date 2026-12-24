#!/usr/bin/env bash
# docker 를 못 쓰는 환경용: 공식 tar.gz 로 Elasticsearch 를 .es/ 아래에 풀어 로컬 프로세스로 띄운다.
# docker-compose.yml 과 같은 포트/설정이라 테스트는 어느 쪽이든 그대로 돈다.
#   scripts/es-local.sh up            # 단일 노드 http://127.0.0.1:19200 (nori 포함, 보안 off)
#   scripts/es-local.sh down
#   scripts/es-local.sh cluster-up    # 3 노드 es1~es3 http://127.0.0.1:19201~19203 (08장)
#   scripts/es-local.sh cluster-down
#   scripts/es-local.sh node-stop es2 | node-start es2   # 08장: 노드 하나 죽였다 살리기
#   scripts/es-local.sh status
set -euo pipefail
cd "$(dirname "$0")/.."
VERSION=9.6.0
ES_DIR=.es
HOME_DIR=$ES_DIR/elasticsearch-$VERSION
TARBALL=$ES_DIR/dist/es.tar.gz
URL=https://artifacts.elastic.co/downloads/elasticsearch/elasticsearch-$VERSION-linux-x86_64.tar.gz

install() {
  if [ ! -x "$HOME_DIR/bin/elasticsearch" ]; then
    mkdir -p "$ES_DIR/dist"
    [ -f "$TARBALL" ] || curl -fL -o "$TARBALL" "$URL"
    tar -xzf "$TARBALL" -C "$ES_DIR"
  fi
  if [ ! -d "$HOME_DIR/plugins/analysis-nori" ]; then
    "$HOME_DIR/bin/elasticsearch-plugin" install --batch analysis-nori
  fi
}

# start NAME CLUSTER HTTP_PORT TRANSPORT_PORT HEAP [extra -E settings...]
start() {
  local name=$1 cluster=$2 http=$3 transport=$4 heap=$5; shift 5
  local dir=$ES_DIR/nodes/$name
  mkdir -p "$dir/data" "$dir/logs" "$ES_DIR/snapshots"   # pid 파일은 절대 경로로 (상대 경로면 ES_HOME 기준으로 풀린다)
  if [ -f "$dir/pid" ] && kill -0 "$(cat "$dir/pid")" 2>/dev/null; then echo "$name: already running"; return; fi
  ES_JAVA_OPTS="-Xms$heap -Xmx$heap" "$HOME_DIR/bin/elasticsearch" -d -p "$PWD/$dir/pid" \
    -E cluster.name="$cluster" -E node.name="$name" \
    -E network.host=127.0.0.1 -E http.port="$http" -E transport.port="$transport" \
    -E path.data="$PWD/$dir/data" -E path.logs="$PWD/$dir/logs" -E path.repo="$PWD/$ES_DIR/snapshots" \
    -E xpack.security.enabled=false -E xpack.ml.enabled=false "$@"
  echo "$name: started (http $http)"
}

stop() {
  local dir=$ES_DIR/nodes/$1
  if [ -f "$dir/pid" ] && kill -0 "$(cat "$dir/pid")" 2>/dev/null; then
    kill "$(cat "$dir/pid")"; echo "$1: stopped"
  else echo "$1: not running"; fi
  rm -f "$dir/pid"
}

wait_http() {
  for _ in $(seq 1 60); do
    curl -s "http://127.0.0.1:$1/_cluster/health" | grep -Eq '"status":"(green|yellow)"' && return 0
    sleep 2
  done
  echo "port $1: not healthy in time" >&2; return 1
}

CLUSTER_OPTS=(-E discovery.seed_hosts=127.0.0.1:19301,127.0.0.1:19302,127.0.0.1:19303 -E cluster.initial_master_nodes=es1,es2,es3)
case "${1:-}" in
  up) install; start single learn 19200 19300 1g -E discovery.type=single-node; wait_http 19200 ;;
  down) stop single ;;
  cluster-up) install; for i in 1 2 3; do start es$i learn-cluster 1920$i 1930$i 512m "${CLUSTER_OPTS[@]}"; done; wait_http 19201 ;;
  cluster-down) for i in 1 2 3; do stop es$i; done ;;
  node-stop) stop "$2" ;;
  node-start) case "$2" in es1|es2|es3) start "$2" learn-cluster "1920${2#es}" "1930${2#es}" 512m "${CLUSTER_OPTS[@]}" ;; single) start single learn 19200 19300 1g -E discovery.type=single-node ;; esac ;;
  status) for d in $ES_DIR/nodes/*/; do n=$(basename "$d"); if [ -f "$d/pid" ] && kill -0 "$(cat "$d/pid")" 2>/dev/null; then echo "$n: running"; else echo "$n: stopped"; fi; done ;;
  *) sed -n '2,10p' "$0"; exit 1 ;;
esac
