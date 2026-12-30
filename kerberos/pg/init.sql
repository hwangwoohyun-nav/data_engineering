-- 첫 기동 때 한 번: 실습용 역할과 DB
CREATE ROLE alice LOGIN;
CREATE ROLE bob LOGIN;
CREATE ROLE bobby LOGIN;
CREATE DATABASE db_enc;
CREATE DATABASE db_map;
CREATE DATABASE db_other;
GRANT ALL ON DATABASE db_enc, db_map, db_other TO alice, bob, bobby;
