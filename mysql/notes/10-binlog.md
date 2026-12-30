# 10. 바이너리 로그와 GTID (Debezium 선행)

한 줄 요약: binlog 는 **커밋된 트랜잭션의 변경**을 파일(`binlog.NNNNNN`, 목록은 `binlog.index`) 에 이벤트 단위로 남기는 서버 레벨 로그다. ROW 포맷에서 한 트랜잭션은 `Gtid → Query(BEGIN) → [Rows_query → Table_map → Write/Update/Delete_rows]… → Xid` 이고, 커밋 전까지는 세션 binlog 캐시에만 있다가 커밋 때 한꺼번에 쓰인다. GTID(`server_uuid:번호`) 는 커밋마다 하나씩 붙고 `gtid_executed` 집합으로 "어디까지 적용했나" 를 파일 위치 없이 말한다. 파이썬 `mysql-replication` 은 `REPLICATION SLAVE` 권한만으로 가짜 레플리카가 되어 이 이벤트를 받는다.

## 핵심 개념

### 파일, 설정
- 이 레포 설정: `log_bin=binlog`(기본값이지만 명시), `binlog_format=ROW`, `binlog_row_image=FULL`, `binlog_row_metadata=FULL`, `binlog_rows_query_log_events=ON`, `binlog_expire_logs_seconds=604800`(7일), `sync_binlog=1`, `gtid_mode=ON`, `enforce_gtid_consistency=ON`, `binlog_checksum=CRC32`, `max_binlog_size=1GB`, `binlog_cache_size=32KB`.
- `SHOW BINARY LOGS` = `binlog.index` 내용, `SHOW BINARY LOG STATUS`(옛 `SHOW MASTER STATUS`) 는 현재 파일/위치/`Executed_Gtid_Set`. 새 파일은 매직 `\xfebin`(4) + `Format_desc`(123) + `Previous_gtids`(71) = 198 바이트에서 시작한다.
- 이벤트는 **19 바이트 공통 헤더**(timestamp 4, type 1, server_id 4, event_size 4, end_log_pos 4, flags 2) 뒤에 본문. 타입 코드: 15 FORMAT_DESCRIPTION, 35 PREVIOUS_GTIDS, 33 GTID, 2 QUERY, 29 ROWS_QUERY, 19 TABLE_MAP, 30/31/32 WRITE/UPDATE/DELETE_ROWS(v2), 16 XID, 5 INTVAR. `end_log_pos` 가 `SHOW BINLOG EVENTS` 의 End_log_pos 와 같다.

### ROW 이벤트
| 문장 | 이벤트 |
|---|---|
| `CREATE TABLE` | `Gtid` + `Query … /* xid=N */` 하나 (원자적 DDL, BEGIN/Xid 없음) |
| 트랜잭션 (INSERT/UPDATE/DELETE) | `Gtid`, `Query BEGIN`, 문장마다 `Rows_query`(원문, `binlog_rows_query_log_events`) → `Table_map`(테이블 id ↔ 이름, FULL 메타데이터면 열 이름/타입/PK) → `*_rows`(`STMT_END_F`), 끝에 `Xid` |
| `TRUNCATE` | `Query` 하나 (175 바이트) |

- `mysqlbinlog --base64-output=DECODE-ROWS -vv` 는 행을 `### UPDATE … ### WHERE @1=2 … ### SET @3=20` 으로 풀어 보여 준다. FULL 이미지는 WHERE/SET 에 **모든 열**, `binlog_row_image=MINIMAL` 은 WHERE 에 PK 만, SET 에 바뀐 열만. `--print-table-metadata` 로 `# Columns(`id` INT NOT NULL, …)`, `# Primary Key(id)`.
- GTID 이벤트의 `last_committed`/`sequence_number` 는 논리 시계(11장 MTA 의존성 추적), `original_commit_timestamp` 는 원 소스의 커밋 시각.
- 100만 행 `DELETE` 는 FULL 로 약 9MB(행마다 id+n 8 바이트 + 헤더, `Delete_rows` 이벤트 1100개로 8KB 씩 쪼개짐), MINIMAL 로 약 5MB, `TRUNCATE` 는 175 바이트. 큰 DELETE 는 레플리카도 행 단위로 다시 지운다.

### STATEMENT / MIXED
- `SET SESSION binlog_format = STATEMENT` 이면 `Intvar(INSERT_ID)` + 문장이 그대로 남고, `UUID()` 같은 비결정 함수는 **경고 1592(Unsafe statement) 만** 내고 그대로 기록된다(레플리카 값이 달라질 수 있다). `MIXED` 는 결정적 문장은 문장으로, 비결정 함수가 들어가면 자동으로 ROW 로 바꾼다. 트랜잭션 안에서는 포맷을 못 바꾼다(1679).

### GTID
- 롤백은 GTID 도 binlog 도 남기지 않고, 커밋 전엔 binlog 위치가 움직이지 않는다. DDL 도 트랜잭션 하나 = GTID 하나.
- `SET gtid_next = 'uuid:N'; BEGIN; COMMIT;` 은 **빈 트랜잭션**(`Query BEGIN`/`Query COMMIT`, Xid 없음) 으로 N 을 실행된 것으로 만든다(레플리카에서 문제 트랜잭션 건너뛰기). 그러면 `gtid_executed` 가 `1-N:N+5` 처럼 구멍이 나고 다음 AUTOMATIC 은 빈 자리부터 채운다.
- 이미 실행된 GTID 를 `gtid_next` 로 주고 문장을 실행하면 **오류 없이 조용히 건너뛴다**(행이 안 들어간다). 레플리카가 같은 트랜잭션을 두 번 받아도 멱등인 원리.
- `WAIT_FOR_EXECUTED_GTID_SET(set, timeout)` 은 0(이미 실행)/1(타임아웃), `GTID_SUBSET`, `GTID_SUBTRACT`. `mysql.gtid_executed` 테이블이 영속 저장소.

### binlog 캐시, sql_log_bin
- 트랜잭션의 이벤트는 세션 `binlog_cache_size`(32KB) 에 쌓이다 넘치면 임시 파일(`Binlog_cache_disk_use` +1) 로 가고, 커밋 때 한꺼번에 binlog 에 써진다(65KB 트랜잭션이 커밋 순간 위치를 65687 옮김). 그래서 큰 트랜잭션은 커밋이 느리고 레플리카도 그때 한꺼번에 받는다.
- `SET SESSION sql_log_bin = 0` 은 그 세션의 변경을 binlog 와 GTID 에서 뺀다 → 레플리카엔 그 행이 없다(불일치의 지름길, 관리 작업에만). 트랜잭션 안에서는 못 바꾸고(1694) GLOBAL 은 없다(1228).

### 보존, 퍼지
- `FLUSH BINARY LOGS` 로 파일을 돌리고, `PURGE BINARY LOGS TO 'binlog.N'`/`BEFORE ts` 는 그 앞 파일을 지우며 `gtid_purged` 가 늘어난다. 쓰고 있는 파일은 `BEFORE NOW()` 로도 안 지워지고, 없는 파일명은 1373, 지운 파일의 `SHOW BINLOG EVENTS` 는 1220. **레플리카/CDC 가 아직 안 읽은 파일을 지우면 복제가 끊긴다** → 테스트는 레플리카의 `WAIT_FOR_EXECUTED_GTID_SET` 을 확인하고 지운다. 자동 만료는 `binlog_expire_logs_seconds`(로테이션/기동 때 적용).

### 파이썬으로 읽기 (mysql-replication 1.0.17)
- `BinLogStreamReader(connection_settings, server_id=고유값, blocking=False, only_schemas=[db], log_file/log_pos 또는 auto_position='gtid set')` 가 `COM_BINLOG_DUMP_GTID` 로 서버에 붙어 레플리카처럼 이벤트를 받는다. 받는 순서: `RotateEvent, FormatDescriptionEvent, PreviousGtidsEvent, GtidEvent, QueryEvent(BEGIN), RowsQueryLogEvent, TableMapEvent, WriteRowsEvent, XidEvent, …`.
- 행 이벤트: `.schema/.table/.rows`(`values`, Update 는 `before_values`/`after_values`), `.columns`(이름은 Table_map 의 FULL 메타데이터에서 — **SELECT 권한 없이도** 열 이름이 온다), `.primary_key`. `GtidEvent.gtid` 를 저장해 두고 다음에 `auto_position='uuid:1-N'` 으로 이어 받으면 그 다음 트랜잭션부터 온다(재시작 위치). `only_events=[WriteRowsEvent, …]` 로 필터.
- 권한: `REPLICATION SLAVE` 없으면 1227, `REPLICATION CLIENT` 는 시작 위치를 안 줄 때(`SHOW BINARY LOG STATUS`) 만 필요. Debezium 체크리스트의 `REPLICATION SLAVE, REPLICATION CLIENT, SELECT(스냅샷), RELOAD`.

## 헷갈렸던 점 / 함정
- `binlog_rows_query_log_events` 를 켜야 원문 SQL(`Rows_query`) 이 남는다. Debezium 의 `query` 필드가 이것.
- 이 레포 테스트(4장) 가 binlog 를 4GB 넘게 만들어 두었다. 10장 purge 테스트가 레플리카 확인 뒤 지운다.
- `VARCHAR(40)` 은 utf8mb4 라 `VARSTRING(160)` 으로 찍힌다(바이트).
- mysql-replication 의 `passwd`/`db` 키는 deprecated → `password`/`database`.

## 오해 → 실제
- 오해: 이미 실행된 GTID 를 `gtid_next` 로 주고 INSERT 하면 오류가 난다. → 실제: 오류 없이 문장이 건너뛰어진다 (`test_gtid_semantics`).
- 오해: STATEMENT 포맷에서 `UUID()` 를 쓰면 1665 오류다. → 실제: 경고 1592 와 함께 문장 그대로 기록 (`test_row_image_minimal_and_statement_mixed_formats`).
- 오해: `REPLICATION CLIENT` 는 binlog 를 읽는 데 항상 필요하다. → 실제: 시작 위치를 주면 `REPLICATION SLAVE` 만으로 된다 (`test_python_binlog_stream_reader_is_a_fake_replica`).
- 오해: 100만 행 DELETE 의 binlog 는 30~40MB 다. → 실제: 2 열 정수 테이블이라 9MB(FULL)/5MB(MINIMAL) (`test_delete_million_rows_vs_truncate_binlog_size`).

## 대응 테스트
- [tests/test_10_binlog.py](../tests/test_10_binlog.py)

## 참고
- binlog 개요/설정: https://dev.mysql.com/doc/refman/26.10/en/binary-log.html , 포맷: https://dev.mysql.com/doc/refman/26.10/en/binary-log-formats.html , MIXED 전환 규칙: https://dev.mysql.com/doc/refman/26.10/en/binary-log-mixed.html
- `binlog_row_image`/`binlog_row_metadata`/`binlog_rows_query_log_events`: https://dev.mysql.com/doc/refman/26.10/en/replication-options-binary-log.html
- `SHOW BINLOG EVENTS`: https://dev.mysql.com/doc/refman/26.10/en/show-binlog-events.html , mysqlbinlog 행 이벤트 보기: https://dev.mysql.com/doc/refman/26.10/en/mysqlbinlog-row-events.html
- 이벤트 헤더/타입: https://dev.mysql.com/doc/dev/mysql-server/latest/page_protocol_replication_binlog_event.html
- GTID: https://dev.mysql.com/doc/refman/26.10/en/replication-gtids-concepts.html , 빈 트랜잭션으로 건너뛰기: https://dev.mysql.com/doc/refman/26.10/en/replication-gtids-failover.html , GTID 함수: https://dev.mysql.com/doc/refman/26.10/en/gtid-functions.html
- `sql_log_bin`: https://dev.mysql.com/doc/refman/26.10/en/set-sql-log-bin.html , PURGE: https://dev.mysql.com/doc/refman/26.10/en/purge-binary-logs.html
- mysql-replication: https://github.com/julien-duponchelle/python-mysql-replication , COM_BINLOG_DUMP_GTID: https://dev.mysql.com/doc/dev/mysql-server/latest/page_protocol_com_binlog_dump_gtid.html
