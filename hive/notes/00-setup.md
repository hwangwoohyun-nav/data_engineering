# 00. 환경: HiveServer2 + Metastore + PostgreSQL

**한 줄 요약**: Hive 는 세 프로세스로 나뉜다. 클라이언트는 **HiveServer2**(Thrift 10000) 에 SQL 을 보내고, HS2 는 **Metastore**(Thrift 9083) 에 테이블 메타데이터를 묻고, Metastore 는 그것을 **관계형 DB**(여기선 PostgreSQL) 에 둔다. 데이터 파일은 그 어디에도 없고 웨어하우스 디렉터리(로컬 파일시스템)에 있다.

## 핵심 개념
- **HiveServer2 (HS2)**: SQL 을 받아 컴파일하고 Tez DAG 로 실행하는 서버. 공식 이미지는 YARN 없이 `tez.local.mode=true` 로 HS2 프로세스 안에서 Tez 를 돌린다 (`SET hive.execution.engine` → `tez`). Web UI 는 10002.
- **Hive Metastore (HMS)**: 데이터베이스/테이블/파티션/열/SerDe 정보를 저장하는 Thrift 서비스. HS2 뿐 아니라 Spark·Trino·pyiceberg 도 여기에 직접 묻는다 (`pymetastore` 로 `list_databases()` 해 보면 HS2 없이도 답한다).
- **백엔드 DB**: HMS 는 메타데이터를 RDBMS 에 둔다. `schematool -initOrUpgradeSchema` 가 `DBS`, `TBLS`, `SDS`, `COLUMNS_V2`, `PARTITIONS`, `VERSION`(스키마 버전 `4.2.0`) 같은 테이블을 만든다. 공식 이미지 기본은 내장 Derby, 여기선 PostgreSQL 로 바꿔 10장에서 직접 들여다본다.
- **웨어하우스**: `hive.metastore.warehouse.dir` 아래에 `CREATE DATABASE` 는 `<이름>.db` 디렉터리를, `CREATE TABLE` 은 그 아래 `<테이블>` 디렉터리를 만든다. HDFS 가 아니라 로컬 파일시스템(`file:`)이라 테스트가 파일을 직접 연다.
- **인증 NONE**: 기본 `hive.server2.authentication=NONE` 은 SASL PLAIN 으로 아무 사용자 이름이나 믿는다 (`logged_in_user()` 가 그 이름). impyla 는 `auth_mechanism="PLAIN"`.
- **두 가지 띄우기**: `docker compose up -d --wait` (이미지 `apache/hive:4.2.1` 1.6GB) 또는 `scripts/hive-local.sh fetch && up`. 로컬 스크립트는 공식 이미지의 Dockerfile/entrypoint.sh 를 그대로 따라 한다: Hadoop 3.4.1 + Hive 4.2.1 + Tez 0.10.5 배포판을 풀고, `schematool` 로 스키마를 만든 뒤 `hive --service metastore` / `hive --service hiveserver2`. Hive 4.2.1 은 **Java 21** 로 컴파일돼 있어(class file 65) 공식 이미지처럼 Temurin 21 JRE 를 받아 쓴다. 로컬 Java 17 로는 `UnsupportedClassVersionError`.

## 헷갈렸던 점 / 함정
- 상수만 있는 `SELECT 1 + 1` 은 Tez 를 타지 않고 바로 답한다. `INSERT ... VALUES` 는 Tez DAG 가 돈다 (HS2 로그에 `Hive Session ID` 와 DAG 요약이 찍힌다).
- `SET key` 는 `key=value` 문자열 한 행을 돌려준다 (값만 오지 않는다).
- 로컬 스크립트 모드와 docker 모드는 Location 문자열이 다르다 (`file:/opt/hive/data/...` vs `file:<repo>/hive/.hive/data/...`). `conftest.host_path()` 가 둘 다 호스트 경로로 바꾼다.

## 오해 → 실제
- **오해**: 인증 NONE 이면 비밀번호도 비워도 된다.
  **실제**: 사용자 이름은 아무거나 되지만 **빈 비밀번호는 `Error validating the login` 으로 거부**된다 (Hive 의 PlainSaslServer 가 빈 비밀번호를 막는다). 아무 문자열이나 넣으면 된다. `test_auth_none_trusts_any_user_but_rejects_empty_password`.
- **오해**: `current_user()` 는 클라이언트가 보낸 사용자 이름이다.
  **실제**: 세션 사용자는 `logged_in_user()` 다. `current_user()` 는 authenticator 가 정한 사용자라서 `hive.server2.enable.doAs=false` 인 기본 설정에선 **HS2 프로세스의 OS 사용자**(docker 면 `hive`)가 나온다. 파일도 그 사용자 소유로 만들어진다. `test_logged_in_user_vs_current_user`.

## 대응 테스트
- [tests/test_00_setup.py](../tests/test_00_setup.py)

## 참고
- 공식 docker 이미지: https://hub.docker.com/r/apache/hive , 패키징 소스(Dockerfile/entrypoint.sh/hive-site.xml): https://github.com/apache/hive/tree/rel/release-4.2.1/packaging/src/docker
- HiveServer2 설정: https://cwiki.apache.org/confluence/display/Hive/Setting+Up+HiveServer2
- Metastore 관리(schematool): https://cwiki.apache.org/confluence/display/Hive/AdminManual+Metastore+Administration
- impyla: https://github.com/cloudera/impyla , pymetastore: https://github.com/Lyle-Chen/pymetastore
