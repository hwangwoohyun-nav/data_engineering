#!/bin/bash
# 첫 초기화 때 entrypoint 가 source 한다 (실행 권한이 있으면 서브셸로 돌려 docker_process_sql 을 못 쓴다; 임시 서버, 소켓 연결). 복제/CDC 용 사용자를 만든다.
# 이 문장들은 binlog 에 남으므로 GTID 로 붙는 레플리카에도 같은 사용자가 생긴다.
set -e
docker_process_sql <<EOSQL
CREATE USER 'repl'@'%' IDENTIFIED BY '${LEARN_MYSQL_REPL_PASSWORD}';
GRANT REPLICATION SLAVE, REPLICATION CLIENT, BACKUP_ADMIN, CLONE_ADMIN ON *.* TO 'repl'@'%';
EOSQL
