# 00. 환경: FE/BE 와 MySQL 프로토콜

**한 줄 요약**: StarRocks 는 **FE**(메타데이터·SQL 파싱/플래닝·MySQL 프로토콜 서버) 와 **BE**(컬럼 저장·벡터화 실행) 두 프로세스로 돌고, 클라이언트에게는 **MySQL 8.0 인 척** 한다. 그래서 `pymysql` 로 그냥 붙지만, 테이블은 MySQL 과 달리 **키 모델 + 분산 방식 + 복제 수** 를 갖고 만들어진다.

## 핵심 개념
- **FE / BE**: FE 는 `9030`(MySQL 프로토콜, `query_port`) 과 `8030`(HTTP) 을 열고 메타데이터(DB/테이블/tablet 위치)와 플랜을 책임진다. BE 는 데이터를 tablet 단위로 저장하고 플랜 조각(fragment)을 실행한다. 운영에서는 FE 3대(leader/follower), BE N대지만 allin1 이미지는 둘 다 한 컨테이너의 `127.0.0.1` 에서 돈다 (`SHOW FRONTENDS` 의 `Role=LEADER`, `SHOW BACKENDS` 의 `Alive=true`).
- **allin1 컨테이너 구조**: supervisord 가 `feservice`, `beservice`, `feproxy`(nginx), `director`(BE 를 FE 에 `ALTER SYSTEM ADD BACKEND` 로 등록하는 초기화 스크립트) 를 띄운다. **feproxy 8080** 이 필요한 이유: Stream Load 같은 HTTP 적재는 FE 가 BE 주소(컨테이너 내부 `127.0.0.1:8040`)로 307 redirect 하는데, 호스트에서는 그 주소에 못 가므로 nginx 가 대신 받아 BE 로 넘긴다. 이 레포는 `127.0.0.1:19030`(MySQL) / `127.0.0.1:18030`(feproxy) 로 뺐다.
- **MySQL 호환**: `SELECT @@version`/`version()` 은 `8.0.33` 을 돌려주고 `current_version()` 이 진짜(`4.1.9-...`). 초기 DB 는 `information_schema` 와 `sys` 뿐이고 `mysql`/`performance_schema` 는 없다. `information_schema.tables` 의 `ENGINE` 은 `StarRocks`.
- **CREATE TABLE 기본값** (`SHOW CREATE TABLE` 로 확인): 키를 안 쓰면 `DUPLICATE KEY`(중복 허용, 정렬 키만 의미) 이고, 분산을 안 쓰면 `DISTRIBUTED BY RANDOM`, 압축 `LZ4`, `fast_schema_evolution=true`, `replication_num` 은 fe.conf 의 `default_replication_num`(이 이미지는 1).
- **복제 수 ≤ 살아 있는 BE 수**: `replication_num=3` 으로 만들면 분석 단계에서 거부된다. BE 가 1대인 학습 환경의 모든 테이블은 복제 1 이다.
- **오류는 MySQL errno 로 온다**: 분석/문법 오류는 errno 1064 → pymysql `ProgrammingError`. 연결 오류만 `OperationalError`.

## 실습 순서
```bash
cd starrocks
cp .env.example .env
docker compose up -d --wait                 # FE 기동 + BE 등록까지 1~2분. healthcheck 는 SHOW BACKENDS 의 Alive=true 를 본다
uv run pytest tests/test_00_setup.py -v
docker exec learn-starrocks mysql -h127.0.0.1 -P9030 -uroot -e 'SHOW BACKENDS\G'   # 이미지에 mysql CLI 가 들어 있다
docker exec learn-starrocks supervisorctl status                                   # feservice/beservice/feproxy/director
docker compose down -v && rm -rf .starrocks
```

## 헷갈렸던 점 / 함정
- **FE 가 meta 디렉터리 여유 공간 5GB 미만이면 기동 자체를 거부한다** (`MetaHelper.checkMetaDir: Free capacity left for meta dir ... is less than 5GB`, supervisord 에는 `feservice FATAL Exited too quickly`). 루트 디스크가 찬 머신에서 docker 볼륨을 쓰면 바로 걸린다. 그래서 compose 가 FE meta/BE storage 를 `./.starrocks/`(여유 있는 디스크) 에 바인드 마운트한다. BE 도 `storage_flood_stage_left_capacity_bytes`(기본 1GB) 아래로 떨어지면 적재를 거부한다.
- 이미지의 자체 HEALTHCHECK 는 `bootstrap_done` 파일 + FE/BE `/api/health` 만 본다. 테스트는 BE 가 FE 에 등록돼 `Alive=true` 여야 하므로 compose 의 healthcheck 를 `SHOW BACKENDS` 로 바꿨다.
- `docker compose down -v` 는 바인드 마운트를 지우지 않는다. 깨끗이 다시 시작하려면 `rm -rf .starrocks`. 반대로 run mode(shared_nothing ↔ shared_data) 가 다른 meta 를 재사용하면 entrypoint 가 거부한다 (14장).
- `SHOW BACKENDS` 의 `TotalCapacity/AvailCapacity` 는 BE storage 가 놓인 호스트 파일시스템 전체 값이다 (바인드 마운트라 /home 의 용량이 보인다).

## 오해 → 실제 (테스트로 확인)
- **오해**: 키를 안 쓰면 앞 열 3개(`id, name, v`)가 `DUPLICATE KEY` 가 된다.
  **실제**: `DUPLICATE KEY(id, name)` 두 개. 앞에서부터 최대 3개를 잡되 **VARCHAR 열은 키의 마지막** 이 된다(prefix index 는 36바이트·VARCHAR 에서 끊기는 규칙을 그대로 따른다). `(id INT, v BIGINT, name VARCHAR, extra INT)` 는 `(id, v, name)` 이 된다. (`test_create_table_defaults`)
- **오해**: `replication_num=3` 거부는 서버 오류라 pymysql `OperationalError` 로 온다.
  **실제**: errno 1064 `ProgrammingError` ("Table replication num should be less than of equal to the number of available BE nodes"). StarRocks 는 분석 단계 오류를 전부 1064 로 돌려준다. (`test_replication_more_than_backends_fails`)

## 대응 테스트
- [tests/test_00_setup.py](../tests/test_00_setup.py)

## 참고
- 아키텍처: https://docs.starrocks.io/docs/introduction/Architecture/
- allin1 이미지 HOWTO: https://github.com/StarRocks/starrocks/blob/main/docker/dockerfiles/allin1/allin1-HOWTO.md
- CREATE TABLE: https://docs.starrocks.io/docs/sql-reference/sql-statements/table_bucket_part_index/CREATE_TABLE/
- 정렬 키/prefix index 규칙: https://docs.starrocks.io/docs/table_design/indexes/Prefix_index_sort_key/
- FE 설정(`default_replication_num`, meta 용량 검사): https://docs.starrocks.io/docs/administration/management/FE_configuration/
