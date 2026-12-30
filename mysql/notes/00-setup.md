# 00. 환경: 스레드 모델, 스토리지 엔진, 설정, 시스템 스키마, Connector/Python

한 줄 요약: MySQL 은 **연결 하나 = 스레드 하나** 인 단일 프로세스 서버(`mysqld` PID 1 의 스레드 ~70개) 이고, 저장은 플러그인 스토리지 엔진(기본 InnoDB) 이 맡는다. 설정은 전역 옵션 파일(`/etc/my.cnf` + `!includedir`) → `mysqld-auto.cnf`(`SET PERSIST`) → `SET GLOBAL`(재기동하면 사라짐) → `SET SESSION` 순으로 겹치고 `performance_schema.variables_info` 가 어디서 온 값인지 말해 준다. Connector/Python 의 `%s` 는 **클라이언트가 문자열로 끼워 넣는** 것이고 `prepared=True` 일 때만 서버 `COM_STMT_PREPARE` 를 쓴다.

## 핵심 개념

### 버전
- 26.10 부터 **달력 버저닝** `YY.M.P.U`: `VERSION()` 은 세 자리 `26.10.0`, `VERSION_WITH_UPDATE()`/`@@version_with_update` 가 네 자리 `26.10.0.1` (9.7 이 마지막 순차 버전, 26.7 이 첫 달력 버전). docker 태그도 `26.10.0.1`.

### 스레드 모델
- 컨테이너의 PID 1 이 `mysqld` 하나이고(살아 있는 mysqld 프로세스는 하나; 기동 때 fork 한 좀비 자식이 하나 남아 있다), 클라이언트 연결마다 **스레드** 를 만든다. `performance_schema.threads` 의 `PROCESSLIST_ID`(= `CONNECTION_ID()`) 행마다 `THREAD_OS_ID` 가 있고 그 id 는 `/proc/1/task/` 에 보인다. `Threads_connected` 가 연결 수.
- 스레드 캐시: `thread_cache_size` 기본값은 `8 + max_connections/100`(= 10). 연결을 닫으면 스레드가 캐시에 들어가고(`Threads_cached`) 다음 연결이 재사용해 `Threads_created` 가 안 는다. 캐시보다 많이 동시에 열면 새로 만든다. (PostgreSQL 의 fork 보다 연결이 훨씬 싸다.)
- 배경 스레드(`TYPE = 'BACKGROUND'`): `thread/sql/main`, `signal_handler`, InnoDB 의 `io_read_thread`×N/`io_write_thread`/`io_ibuf_thread`, `page_flush_coordinator_thread`, `srv_purge_thread`+`srv_worker_thread`, redo 의 `log_writer`/`log_flusher`/`log_checkpointer`/`log_files_governor`, `srv_master_thread`, `dict_stats_thread`, `buf_dump_thread`, X Plugin 의 `mysqlx/acceptor_network`. 소스엔 `replica_io`/`replica_sql` 이 없다.
- `innodb_read_io_threads` 기본값은 이제 고정 4 가 아니라 **코어 수/2 로 자동 조절**(48 코어 → 24).

### 스토리지 엔진 플러그인
- `SHOW ENGINES`: InnoDB 가 `DEFAULT`(Transactions/XA/Savepoints YES), MyISAM/MEMORY/CSV/ARCHIVE/BLACKHOLE/MRG_MYISAM/PERFORMANCE_SCHEMA 는 YES, FEDERATED 는 NO. `information_schema.PLUGINS` 에서 `PLUGIN_TYPE = 'STORAGE ENGINE'`, InnoDB 는 `LOAD_OPTION = FORCE`. `learn.cnf` 의 `plugin-load-add` 로 올린 `rpl_semi_sync_source`/`clone` 도 여기 보인다.
- 테이블마다 엔진을 고른다(`ENGINE=MyISAM`). 파일은 엔진마다 다르다: InnoDB 는 `<db>/<table>.ibd` 하나(데이터 사전 정보 SDI 가 그 안에 있다), MyISAM 은 `.MYD`+`.MYI` 와 **별도 `<table>_<N>.sdi`**, MEMORY 는 데이터 파일 없이 `.sdi` 만. `information_schema.TABLES.ENGINE` 으로 확인.

### 설정 층과 variables_info
- 공식 이미지의 `/etc/my.cnf` 가 `!includedir /etc/mysql/conf.d/` 로 `learn.cnf` 를 읽는다. 둘 다 `VARIABLE_SOURCE = 'GLOBAL'`(전역 옵션 파일) 이고 `VARIABLE_PATH` 가 어느 파일인지 알려 준다. 컴파일 기본값은 `COMPILED`, 런타임에 `SET GLOBAL`/`SET PERSIST` 로 바꾼 값은 `DYNAMIC`, 재기동 때 `mysqld-auto.cnf` 에서 읽은 값은 `PERSISTED`. (`EXPLICIT` 은 `--defaults-file`, `EXTRA`/`LOGIN`/`SERVER`/`USER`/`COMMAND_LINE` 도 있지만 이 구성엔 없다.)
- `SET GLOBAL` 은 **새 세션부터** 적용된다. 이미 열린 세션은 자기 세션 값을 그대로 쓴다. `SET SESSION` 은 그 세션만. 재기동하면 `SET GLOBAL` 값은 사라진다.
- `SET PERSIST` 는 값을 적용하면서 datadir 의 `mysqld-auto.cnf`(JSON, `"Version": 2`, `mysql_dynamic_variables`/`mysql_static_variables`, 바꾼 사용자·타임스탬프 메타데이터) 에도 쓴다. 이 파일은 모든 옵션 파일 **뒤에** 읽혀서 `learn.cnf` 의 값을 덮는다 (`long_query_time = 0.5` → PERSIST 2 → 재기동 뒤 2). `performance_schema.persisted_variables` 로 내용을 보고 `RESET PERSIST [IF EXISTS] name` 으로 지운다.
- 재기동이 필요한 읽기 전용 변수(`innodb_buffer_pool_instances` 등) 는 `SET PERSIST` 가 "read only variable" 로 거부되고 `SET PERSIST_ONLY` 만 된다(지금 값은 안 바뀌고 다음 기동에 적용, `mysql_static_variables` 에 기록).

### 시스템 스키마
- `information_schema` 테이블은 데이터 사전 위의 `SYSTEM VIEW` 다 (8.0+: `.frm` 없음, 사전은 `mysql.ibd` 안의 숨은 테이블). `mysql.tables` 같은 DD 테이블은 `SHOW TABLES` 에 안 나오고 직접 읽으면 `3554 Access to data dictionary table ... is rejected`.
- `mysql` 스키마: 권한 테이블(`user`/`db`/`tables_priv`), 통계(`innodb_table_stats`/`innodb_index_stats`), 복제 메타(`slave_master_info`/`slave_relay_log_info`/`gtid_executed`), 로그 테이블(`slow_log`/`general_log`, 엔진 CSV), `plugin`/`component`/`time_zone`.
- `performance_schema` 는 전부 PERFORMANCE_SCHEMA 엔진, `sys` 는 그 위의 뷰/프로시저(`sys.version`).
- InnoDB 의 `information_schema.INNODB_*` 테이블(`INNODB_TRX` 등) 은 **0.1초 캐시** 라 커밋 직후에도 잠깐 옛 트랜잭션이 보인다.

### 데이터 디렉터리
- `mysql.ibd`(데이터 사전), `ibdata1`(시스템 테이블스페이스: change buffer, doublewrite 아님), `undo_001`/`undo_002`, `#innodb_redo/#ib_redoN`(32개, 8.0.30+; `ib_logfile0` 없음), `#innodb_temp/temp_N.ibt`, `#ib_16384_0.dblwr`(doublewrite), `ib_buffer_pool`(버퍼 풀 덤프), `binlog.000001` + `binlog.index`, `auto.cnf`(`server_uuid`), `mysqld-auto.cnf`, 스키마 디렉터리(`mysql/`, `sys/`, `<db>/`), SSL 인증서/RSA 키.
- `information_schema.INNODB_TABLESPACES` 에는 `mysql`(General), `innodb_temporary`(System), `innodb_undo_00N`(Undo), 그리고 테이블마다 `Single` 이 보이지만 **시스템 테이블스페이스(space 0, ibdata1) 는 없다**. `INNODB_DATAFILES` 는 `ibdata1`/undo/테이블 `.ibd` 경로를 주고 `mysql.ibd` 는 없다 (SPACE 열은 bytes 로 온다).

### sql_mode
- 기본 `ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION`. strict 면 `INT` 에 `'abc'` 는 `1366`(HY000 → 커넥터 `DatabaseError`), 긴 문자열은 `1406 Data too long`(22001 → `DataError`). `sql_mode = ''` 면 경고(`1366`, `1265`) 만 내고 `0`/잘린 값을 넣는다. `SELECT 1/0` 은 모드와 상관없이 NULL + 경고 `1365`.
- `ONLY_FULL_GROUP_BY` 는 **함수 종속** 을 안다: PK 로 GROUP BY 하면 다른 열을 그냥 SELECT 해도 되고, 비키 열로 GROUP BY 하면 `1055 ... not functionally dependent`.

### Connector/Python (26.10.0) 과 PyMySQL
- C 확장(`HAVE_CEXT`, `CMySQLConnection`) 이 기본. `%s` 는 **클라이언트측 치환**: 값을 이스케이프해 SQL 문자열을 만들어 보낸다(`cursor.statement` 로 보인다, `Com_stmt_prepare` 안 는다). 그래서 `SET SESSION x = %s` 도 되고, 인젝션 안전성은 이스케이프 품질에 달렸다. 식별자는 따옴표가 붙어 `1064`.
- `cursor(prepared=True)` 면 `?` 자리표시자로 서버 `PREPARE`(`Com_stmt_prepare` +1, `Prepared_stmt_count`). MySQL 은 `SET` 도 PREPARE 할 수 있다 (PostgreSQL 의 `$1` 은 유틸리티 문장에 못 쓰는 것과 다름). 식별자 자리엔 `?` 가 못 온다.
- 커넥터 기본 `autocommit=False`: 서버 기본은 `@@autocommit = 1` 이지만 접속 때 세션을 0 으로 바꾼다. 첫 문장부터 트랜잭션이 열려 `INNODB_TRX` 에 `RUNNING` 으로 보이고 `commit()` 전엔 남이 못 본다. DDL 은 암시적 커밋. 이 레포의 `conftest.connect()` 는 `autocommit=True` 를 준다.
- 기본 커서는 unbuffered: 결과를 다 읽기 전에 다음 `execute` 를 하면 `InternalError: Unread result found`. `buffered=True` 면 실행 때 전부 받아 두고 `rowcount` 도 바로 맞다.
- 다중 문장: 9.x 부터 `multi=` 인자 없이 `execute("SELECT 1; SELECT 2, 3")` 가 되고 `nextset()` 으로 다음 결과로 넘어간다(없으면 `None`).
- 경고는 `get_warnings=True` 일 때만 가져오고(`cursor.warnings`, `fetchwarnings()` 는 deprecated) 동시에 파이썬 `UserWarning` 도 낸다. `connect(sql_mode="")` 는 빈 문자열이라 무시된다(`SET SESSION sql_mode = ''` 로).
- PyMySQL(순수 파이썬) 도 `%s` 클라이언트측 치환(`mogrify` 로 확인) 이고 기본 autocommit=False(`SET AUTOCOMMIT = 0` 을 보낸다). 서버측 prepared 는 지원하지 않는다.

## 헷갈렸던 점 / 함정
- docker 이미지(server-minimal RPM) 엔 `ps` 도 `innochecksum`/`ibd2sdi`/`mysqlbinlog`(mysqlsh 의 것만) 도 없다. `Dockerfile` 이 같은 버전 RPM 에서 바이너리만 꺼내 넣는다. 프로세스는 `/proc` 으로 본다.
- `/docker-entrypoint-initdb.d/*.sh` 는 실행 권한이 **없어야** entrypoint 가 `source` 해서 `docker_process_sql` 을 쓸 수 있다 (실행 권한이 있으면 서브셸로 돌려 `command not found`).
- 설정 파일에 `loose-rpl_semi_sync_*` 를 두면 `--initialize` 단계에서 "unknown variable" 경고가 한 번 나온다(플러그인이 아직 없어서). 기동엔 문제없다.
- 모듈 스코프 연결을 쓰는 테스트 파일에서 서버를 재기동하면 뒤 테스트가 `MySQL Connection not available` 이 된다. 재기동 테스트는 파일 끝에 둔다.

## 오해 → 실제
- 오해: 옵션 파일(`learn.cnf`) 에서 온 값은 `VARIABLE_SOURCE = 'EXPLICIT'` 이다. → 실제: `GLOBAL`(전역 옵션 파일과 그 includedir). `EXPLICIT` 은 `--defaults-file` 로 준 파일일 때만 (`test_variable_sources`).
- 오해: `SET PERSIST` 하면 바로 `PERSISTED` 로 보인다. → 실제: 그 순간엔 `DYNAMIC` 이고 **재기동해서 `mysqld-auto.cnf` 에서 읽었을 때** `PERSISTED` + `VARIABLE_PATH = .../mysqld-auto.cnf` 가 된다 (`test_set_persist_writes_mysqld_auto_cnf`, `test_restart_keeps_persisted_and_drops_set_global`).
- 오해: `mysqld-auto.cnf` 는 `{"mysql_server": {...}}` 형식이고 Host 메타데이터는 `%` 다. → 실제: `"Version": 2` 에 `mysql_dynamic_variables`/`mysql_static_variables` 로 나뉘고 `Metadata.Host` 는 빈 문자열 (`test_set_persist_writes_mysqld_auto_cnf`).
- 오해: 서버측 prepared(`?`) 로는 `SET` 을 못 한다 (psycopg 처럼). → 실제: 된다. MySQL 은 `SET` 을 preparable 문장으로 허용한다 (`test_connector_binds_client_side_unless_prepared`).
- 오해: MEMORY 테이블은 파일이 하나도 없고 MyISAM 은 `.MYD`/`.MYI` 뿐이다. → 실제: 둘 다 `<table>_<N>.sdi`(데이터 사전 정보) 파일이 스키마 디렉터리에 따로 생긴다. InnoDB 만 SDI 를 `.ibd` 안에 둔다 (`test_storage_engines_are_plugins`).
- 오해: `SELECT id, n ... GROUP BY id` 는 `ONLY_FULL_GROUP_BY` 에 걸린다. → 실제: `id` 가 PK 라 `n` 이 함수 종속이므로 통과. `GROUP BY n` 에 `id` 를 고르면 `1055` (`test_sql_mode_strict_rejects_bad_values`).
- 오해: `commit()` 직후 `INNODB_TRX` 에서 그 트랜잭션이 바로 사라진다. → 실제: InnoDB I_S 테이블은 0.1초 캐시라 잠깐 남는다 (`test_connector_autocommit_default_off`).
- 오해: `innodb_read_io_threads` 기본값은 4 다. → 실제: 코어 수/2 = 24 (`test_background_threads`).
- 오해: `INNODB_TABLESPACES` 에 `innodb_system` 이, `INNODB_DATAFILES` 에 `./mysql.ibd` 가 보인다. → 실제: 둘 다 안 보인다. 시스템 테이블스페이스는 `INNODB_DATAFILES` 에 `ibdata1` 로만, `mysql` 사전 테이블스페이스는 `INNODB_TABLESPACES` 에만 (`test_data_directory_layout`).
- 오해: `1366 Incorrect integer value` 는 커넥터 `DataError` 다. → 실제: SQLSTATE `HY000` 이라 `DatabaseError`. `1406 Data too long`(22001) 이 `DataError` (`test_sql_mode_strict_rejects_bad_values`).

## 대응 테스트
- [tests/test_00_setup.py](../tests/test_00_setup.py)

## 참고
- 달력 버저닝: https://dev.mysql.com/doc/refman/26.10/en/mysql-releases.html , `VERSION_WITH_UPDATE()`: https://dev.mysql.com/doc/refman/26.10/en/information-functions.html
- 옵션 파일과 includedir: https://dev.mysql.com/doc/refman/26.10/en/option-files.html , `SET PERSIST`/`mysqld-auto.cnf`: https://dev.mysql.com/doc/refman/26.10/en/persisted-system-variables.html , `variables_info`: https://dev.mysql.com/doc/refman/26.10/en/performance-schema-variables-info-table.html
- 스레드 캐시 `thread_cache_size`: https://dev.mysql.com/doc/refman/26.10/en/server-system-variables.html#sysvar_thread_cache_size , `performance_schema.threads`: https://dev.mysql.com/doc/refman/26.10/en/performance-schema-threads-table.html
- 스토리지 엔진: https://dev.mysql.com/doc/refman/26.10/en/storage-engines.html , 데이터 사전과 SDI: https://dev.mysql.com/doc/refman/26.10/en/data-dictionary.html , https://dev.mysql.com/doc/refman/26.10/en/serialized-dictionary-information.html
- InnoDB I_S 테이블 캐시: https://dev.mysql.com/doc/refman/26.10/en/information-schema-innodb-trx-table.html
- `sql_mode`: https://dev.mysql.com/doc/refman/26.10/en/sql-mode.html , GROUP BY 함수 종속: https://dev.mysql.com/doc/refman/26.10/en/group-by-functional-dependence.html
- Connector/Python: prepared statement https://dev.mysql.com/doc/connector-python/en/connector-python-api-mysqlcursorprepared.html , `cursor.execute`/nextset https://dev.mysql.com/doc/connector-python/en/connector-python-api-mysqlcursor-execute.html , 연결 인자 https://dev.mysql.com/doc/connector-python/en/connector-python-connectargs.html
- PyMySQL: https://pymysql.readthedocs.io/en/latest/
- 공식 docker 이미지: https://hub.docker.com/_/mysql
