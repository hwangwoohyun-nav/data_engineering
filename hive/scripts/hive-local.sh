#!/usr/bin/env bash
# docker 이미지를 받을 수 없을 때 docker-compose.yml 과 같은 구성(HMS + HiveServer2, 백엔드 PostgreSQL)을 로컬 프로세스로 띄운다.
# 공식 이미지(apache/hive:4.2.1)가 하는 일을 그대로 한다: Hadoop/Hive/Tez 배포판을 풀고, entrypoint.sh 처럼 schematool 로 스키마를
# 만든 뒤 `hive --service metastore` 와 `hive --service hiveserver2` 를 실행한다. 포트는 compose 와 같다.
# PostgreSQL 만은 compose 의 postgres 서비스를 쓴다 (postgres:15 이미지는 작다).
#   scripts/hive-local.sh fetch    # 배포판 + Temurin 21 JRE 다운로드/압축 해제 (.hive/dist, .hive/{jre,hadoop,hive,tez}; 1.6GB)
#   scripts/hive-local.sh up       # postgres(docker) + metastore + hiveserver2 기동, 포트 열릴 때까지 대기
#   scripts/hive-local.sh down     # metastore/hiveserver2 종료 (postgres 는 docker compose stop postgres)
#   scripts/hive-local.sh status | logs
set -euo pipefail
TOPIC="$(cd "$(dirname "$0")/.." && pwd)"
HIVE_LOCAL="${TOPIC:?}/.hive"
HIVE_VERSION=4.2.1; HADOOP_VERSION=3.4.1; TEZ_VERSION=0.10.5; PG_JDBC_VERSION=42.7.3   # Hive 4.2.1 의 pom.xml 이 정한 조합
DIST="$HIVE_LOCAL/dist"
export HADOOP_HOME="$HIVE_LOCAL/hadoop" HIVE_HOME="$HIVE_LOCAL/hive" TEZ_HOME="$HIVE_LOCAL/tez"
export HIVE_CONF_DIR="$HIVE_LOCAL/conf" HADOOP_CONF_DIR="$HIVE_LOCAL/conf" TEZ_CONF_DIR="$HIVE_LOCAL/conf"
# Hive 4.2.1 은 Java 21 로 컴파일돼 있다(class file 65). 공식 이미지(eclipse-temurin:21 JRE)처럼 Temurin 21 JRE 를 .hive/jre 에 받아 쓴다.
export JAVA_HOME="$HIVE_LOCAL/jre"
LOGS="$HIVE_LOCAL/logs"

fetch() {
  mkdir -p "$DIST"
  dl() { [ -s "$DIST/$2" ] || curl -fL --retry 3 -o "$DIST/$2" "$1"; }
  dl "https://downloads.apache.org/hive/hive-$HIVE_VERSION/apache-hive-$HIVE_VERSION-bin.tar.gz" "apache-hive-$HIVE_VERSION-bin.tar.gz"
  dl "https://archive.apache.org/dist/hadoop/core/hadoop-$HADOOP_VERSION/hadoop-$HADOOP_VERSION.tar.gz" "hadoop-$HADOOP_VERSION.tar.gz"
  dl "https://downloads.apache.org/tez/$TEZ_VERSION/apache-tez-$TEZ_VERSION-bin.tar.gz" "apache-tez-$TEZ_VERSION-bin.tar.gz"
  dl "https://repo1.maven.org/maven2/org/postgresql/postgresql/$PG_JDBC_VERSION/postgresql-$PG_JDBC_VERSION.jar" "postgresql-$PG_JDBC_VERSION.jar"
  dl "https://api.adoptium.net/v3/binary/latest/21/ga/linux/x64/jre/hotspot/normal/eclipse" "temurin-21-jre.tar.gz"
  if [ ! -d "$JAVA_HOME" ]; then mkdir -p "$JAVA_HOME" && tar -xzf "$DIST/temurin-21-jre.tar.gz" -C "$JAVA_HOME" --strip-components=1; fi
  if [ ! -d "$HADOOP_HOME" ]; then
    tar -xzf "$DIST/hadoop-$HADOOP_VERSION.tar.gz" -C "$HIVE_LOCAL" && mv "$HIVE_LOCAL/hadoop-$HADOOP_VERSION" "$HADOOP_HOME"
    rm -r "${HADOOP_HOME:?}/share/doc"   # 공식 이미지도 문서는 뺀다 (수백 MB)
  fi
  if [ ! -d "$HIVE_HOME" ]; then tar -xzf "$DIST/apache-hive-$HIVE_VERSION-bin.tar.gz" -C "$HIVE_LOCAL" && mv "$HIVE_LOCAL/apache-hive-$HIVE_VERSION-bin" "$HIVE_HOME"; fi
  if [ ! -d "$TEZ_HOME" ]; then tar -xzf "$DIST/apache-tez-$TEZ_VERSION-bin.tar.gz" -C "$HIVE_LOCAL" && mv "$HIVE_LOCAL/apache-tez-$TEZ_VERSION-bin" "$TEZ_HOME"; fi
  cp -f "$DIST/postgresql-$PG_JDBC_VERSION.jar" "$HIVE_HOME/lib/postgres.jar"   # 공식 이미지가 bind mount 하는 자리
  echo "fetched: $HADOOP_HOME $HIVE_HOME $TEZ_HOME $JAVA_HOME ($("$JAVA_HOME/bin/java" -version 2>&1 | head -1))"
}

write_conf() {
  [ -f "$TOPIC/.env" ] || { echo ".env 가 필요하다 (cp .env.example .env)"; exit 1; }
  local pw; pw="$(grep -E '^LEARN_PG_PASSWORD=' "$TOPIC/.env" | cut -d= -f2-)"
  mkdir -p "$HIVE_CONF_DIR" "$LOGS" "$HIVE_LOCAL/data/warehouse" "$HIVE_LOCAL/data/staging" "$HIVE_LOCAL/scratch" "$HIVE_LOCAL/install"
  [ -e "$TOPIC/data" ] || ln -s .hive/data "$TOPIC/data"   # 경로에 숨김 디렉터리(.hive)가 끼면 ACID 테이블이 0행으로 읽힌다
  sed -e "s|@HIVE_LOCAL@|$HIVE_LOCAL|g" -e "s|@TOPIC@|$TOPIC|g" -e "s|@PG_PASSWORD@|$pw|g" "$TOPIC/etc/hive-site.local.xml" > "$HIVE_CONF_DIR/hive-site.xml"
  cp -f "$HIVE_HOME/conf/hive-log4j2.properties.template" "$HIVE_CONF_DIR/hive-log4j2.properties" 2>/dev/null || true
}

wait_port() { local p=$1 n=${2:-120}; for _ in $(seq "$n"); do (exec 3<>/dev/tcp/127.0.0.1/"$p") 2>/dev/null && return 0; sleep 1; done; echo "port $p 가 ${n}s 안에 열리지 않음"; return 1; }

up() {
  [ -d "$HIVE_HOME" ] && [ -d "$JAVA_HOME" ] || fetch
  write_conf
  (cd "$TOPIC" && docker compose up -d --wait postgres)
  export HADOOP_CLASSPATH="$TEZ_HOME/*:$TEZ_HOME/lib/*"
  # 공식 entrypoint.sh 와 같다: 스키마 초기화(이미 있으면 upgrade 검사만) → 서비스 실행. --skiphadoopversion 등은 기동 시간을 줄인다.
  HADOOP_CLIENT_OPTS="-Xmx1G" "$HIVE_HOME/bin/schematool" -dbType postgres -initOrUpgradeSchema > "$LOGS/schematool.out" 2>&1 || { tail -20 "$LOGS/schematool.out"; exit 1; }
  if ! (exec 3<>/dev/tcp/127.0.0.1/9083) 2>/dev/null; then
    HADOOP_CLIENT_OPTS="-Xmx1G -Dhive.log.dir=$LOGS -Dhive.log.file=metastore.log" \
      nohup "$HIVE_HOME/bin/hive" --skiphadoopversion --skiphbasecp --service metastore > "$LOGS/metastore.out" 2>&1 &
    echo $! > "$HIVE_LOCAL/metastore.pid"
    wait_port 9083
  fi
  if ! (exec 3<>/dev/tcp/127.0.0.1/10000) 2>/dev/null; then
    HADOOP_CLIENT_OPTS="-Xmx2G -Dhive.log.dir=$LOGS -Dhive.log.file=hiveserver2.log" \
      nohup "$HIVE_HOME/bin/hive" --skiphadoopversion --skiphbasecp --service hiveserver2 > "$LOGS/hiveserver2.out" 2>&1 &
    echo $! > "$HIVE_LOCAL/hiveserver2.pid"
    wait_port 10000 180
  fi
  status
}

down() {
  for s in hiveserver2 metastore; do
    local pidfile="${HIVE_LOCAL:?}/${s:?}.pid"
    if [ -f "$pidfile" ]; then
      pkill -TERM -P "$(cat "$pidfile")" 2>/dev/null || true
      kill "$(cat "$pidfile")" 2>/dev/null || true
      rm -f "$pidfile"
    fi
  done
  pkill -f 'org.apache.hive.service.server.HiveServer2' 2>/dev/null || true
  pkill -f 'org.apache.hadoop.hive.metastore.HiveMetaStore' 2>/dev/null || true
  for p in 10000 9083; do for _ in $(seq 30); do (exec 3<>/dev/tcp/127.0.0.1/"$p") 2>/dev/null || break; sleep 1; done; done   # 포트가 닫힐 때까지 (바로 up 해도 되게)
  echo "stopped (postgres 는 그대로. 내리려면: docker compose stop postgres)"
}

status() {
  for p in 15434:postgres 9083:metastore 10000:hiveserver2 10002:hs2-webui; do
    if (exec 3<>/dev/tcp/127.0.0.1/"${p%%:*}") 2>/dev/null; then echo "${p#*:} 127.0.0.1:${p%%:*} up"; else echo "${p#*:} 127.0.0.1:${p%%:*} DOWN"; fi
  done
}
logs() { tail -n 50 "$LOGS"/*.log "$LOGS"/*.out 2>/dev/null; }

case "${1:-}" in fetch|up|down|status|logs) "$1" ;; *) echo "usage: $0 {fetch|up|down|status|logs}"; exit 1 ;; esac
