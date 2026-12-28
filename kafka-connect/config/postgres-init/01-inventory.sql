-- 원천 PostgreSQL 의 초기 상태. 테스트는 모듈마다 자기 스키마(learn_NN_<uuid>) 를 만들어 쓰고 이 테이블은 손대지 않는다.
CREATE SCHEMA inventory;
CREATE TABLE inventory.products (
    id          serial PRIMARY KEY,
    name        text NOT NULL,
    price       numeric(10, 2) NOT NULL,
    updated_at  timestamptz NOT NULL DEFAULT now()
);
INSERT INTO inventory.products (name, price) VALUES ('scooter', 3.14), ('car battery', 8.1), ('12-pack drill bits', 0.8);
-- Debezium 전용 역할: REPLICATION(슬롯/스트리밍) + publication 을 만들 수 있게 테이블 소유권 대신 CREATE 권한. 테스트는 보통 superuser 로 붙는다.
CREATE ROLE debezium WITH LOGIN REPLICATION PASSWORD 'learn-kc-dbz-pg0';
GRANT ALL ON DATABASE inventory TO debezium;
GRANT USAGE ON SCHEMA inventory TO debezium;
GRANT SELECT ON ALL TABLES IN SCHEMA inventory TO debezium;
