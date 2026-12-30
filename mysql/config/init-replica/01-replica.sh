#!/bin/bash
# 레플리카 첫 초기화: 소스에 GTID auto-position 으로 붙고, 재시작 뒤에도 남도록 SET PERSIST 로 읽기 전용을 켠다.
# (entrypoint 의 임시 서버는 --skip-networking 이지만 서버가 바깥으로 거는 연결(receiver 스레드) 은 된다.)
set -e
docker_process_sql <<EOSQL
CHANGE REPLICATION SOURCE TO
  SOURCE_HOST = 'mysql', SOURCE_PORT = 3306,
  SOURCE_USER = 'repl', SOURCE_PASSWORD = '${LEARN_MYSQL_REPL_PASSWORD}',
  SOURCE_AUTO_POSITION = 1,
  GET_SOURCE_PUBLIC_KEY = 1,
  SOURCE_CONNECT_RETRY = 2, SOURCE_RETRY_COUNT = 30,
  SOURCE_HEARTBEAT_PERIOD = 1;
START REPLICA;
SET PERSIST super_read_only = ON;
SET PERSIST read_only = ON;
EOSQL
