# 13. Python 연계: SQLAlchemy, pandas, Arrow Flight SQL

**한 줄 요약**: StarRocks 는 MySQL 프로토콜이라 pymysql/SQLAlchemy/pandas 가 그대로 붙고, `starrocks` dialect 를 쓰면 `PRIMARY KEY`/`DISTRIBUTED BY` 같은 StarRocks 고유 DDL 옵션을 Python 에서 만들고 반영(reflect)할 수 있다. 대량 **적재** 는 `to_sql` 보다 Stream Load(CSV 한 덩어리) 가 빠르고, 대량 **조회** 는 Arrow Flight SQL(ADBC) 이 열 지향으로 받아 MySQL 프로토콜보다 훨씬 빠르며 서버 타입(int32/float32)을 그대로 가져온다.

## 핵심 개념
- **SQLAlchemy dialect** (`pip install starrocks`, URL `starrocks://user:pw@host:9030/db`): 드라이버는 pymysql. `Table(..., starrocks_primary_key="id", starrocks_distributed_by="HASH(id)", starrocks_properties=(("replication_num","1"),))` 로 테이블 옵션을 주고, `inspect(engine).get_table_options()` 가 `starrocks_primary_key`/`starrocks_distributed_by`/`starrocks_engine`/`starrocks_properties` 를 되돌려 준다(Alembic autogenerate 의 기반). 열/PK 반영도 된다.
- **pandas**: `read_sql(sql, engine)` 은 MySQL 텍스트 프로토콜로 받아 pandas 가 타입을 추정(INT → int64, FLOAT → float64). `to_sql(method="multi", chunksize=…)` 은 다중 행 INSERT 문으로 적재되는데, 같은 2만 행을 CSV 로 만들어 Stream Load(`PUT /api/<db>/<table>/_stream_load`) 하면 더 빠르다(테스트에서 단정). 적재 경로는 03장.
- **Arrow Flight SQL** (4.x, FE/BE 의 `arrow_flight_port`, FE `JAVA_OPTS` 에 `--add-opens=java.base/java.nio=org.apache.arrow.memory.core,ALL-UNNAMED`): 클라이언트는 `adbc_driver_flightsql.dbapi.connect(uri="grpc://fe:19408", db_kwargs={USERNAME, PASSWORD})`. `cursor.execute()` 뒤 `fetchallarrow()` 가 `pyarrow.Table`, `fetch_df()` 가 DataFrame. DDL/DML/`USE`/`SET` 도 같은 커서로 된다. 스키마는 서버 타입 그대로(`id: int32 not null, score: float`).
- **속도**: 50만 행 × 3열(int, double, string) 조회에서 Flight 가 pymysql `fetchall` 과 pandas `read_sql` 보다 빨랐다(행 단위 텍스트 인코딩/디코딩이 없다). `arrow.to_pandas()` 는 서버 타입(int32)을 유지하고, MySQL 경로는 int64 로 바뀐다.
- **프록시**: `@@arrow_flight_proxy_enabled` 기본 `true` → FE 가 BE 결과를 중계한다(클라이언트가 BE 에 직접 못 붙는 k8s/사설망용). 끄면 FE 가 BE 주소(`priority_networks` 의 127.0.0.1:19419)를 알려주므로 호스트 포트를 같은 번호로 매핑해야 한다(`docker-compose.yml`).

## 헷갈렸던 점 / 함정
- Flight 포트는 FE/BE 가 **서로 달라야** 하고 둘 다 설정해야 한다. allin1 이미지엔 설정이 없어 `conf/fe.conf`/`conf/be.conf` 를 바인드 마운트했다(entrypoint 가 `priority_networks` 를 덧붙이므로 읽기 전용으로 마운트하면 안 된다).
- ADBC 연결은 "Cannot disable autocommit" 경고를 낸다. StarRocks 가 트랜잭션 비활성화를 지원하지 않아 DB-API 의 autocommit=False 가 안 된다는 뜻이고 무시해도 된다.
- `to_sql` 은 pandas 가 SQLAlchemy 에 테이블이 있는지 묻고 INSERT 문을 만들어 보낸다. 수십만 행이면 문자열 SQL 이 거대해진다. Stream Load/`FILES()`(04장) 로.

## 오해 → 실제 (테스트로 확인)
- **오해**: Arrow 결과를 pandas 로 바꾸면 `read_sql` 과 같은 dtype(int64) 이 된다.
  **실제**: 서버 타입 int32 그대로. MySQL 경로만 텍스트 → int64 추정. (`test_arrow_flight_is_faster_than_mysql_protocol_for_wide_results`)

## 대응 테스트
- [tests/test_13_python.py](../tests/test_13_python.py) (Flight 포트 `127.0.0.1:19408` 에 못 붙으면 Flight 테스트만 skip)

## 참고
- Arrow Flight SQL: https://docs.starrocks.io/docs/unloading/arrow_flight/
- SQLAlchemy/Alembic: https://docs.starrocks.io/docs/integrations/starrocks_sqlalchemy/
- starrocks (PyPI): https://pypi.org/project/starrocks/
- ADBC Flight SQL driver: https://arrow.apache.org/adbc/current/driver/flight_sql.html
