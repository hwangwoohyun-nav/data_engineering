#!/bin/bash
# Debezium MySQL 커넥터용 사용자. 공식 문서의 최소 권한: SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT (+ 스냅샷 잠금용 LOCK TABLES).
set -e
mysql -uroot -p"$MYSQL_ROOT_PASSWORD" <<SQL
CREATE USER 'debezium'@'%' IDENTIFIED BY '${LEARN_KC_MYSQL_DBZ_PASSWORD}';
GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT, LOCK TABLES ON *.* TO 'debezium'@'%';
-- 테스트가 자기 DB(learn_08_<uuid>) 를 만들고 지울 수 있게 root 로 붙지만, 커넥터는 debezium 사용자로 읽는다.
CREATE TABLE inventory.products (id INT AUTO_INCREMENT PRIMARY KEY, name VARCHAR(255) NOT NULL, price DECIMAL(10,2) NOT NULL);
INSERT INTO inventory.products (name, price) VALUES ('scooter', 3.14), ('car battery', 8.1), ('12-pack drill bits', 0.8);
SQL
