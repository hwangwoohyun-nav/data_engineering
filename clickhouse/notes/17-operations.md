# 17. 운영: 접근 제어, 쿼터, 백업/복원, 모니터링, SYSTEM 명령 (+ StarRocks 비교)

한 줄 요약: 접근 제어는 SQL 로 만든 사용자/역할/행 정책/설정 프로필/쿼터가 `local_directory` 에 저장되고(`users.xml` 의 `default` 는 SQL 로 못 고친다), 권한 검사(497) → readonly(164) → 설정 제약(452) 순으로 막힌다. 백업은 `BACKUP TABLE|DATABASE|ALL TO Disk('backups', …)|S3(…)` 가 파트 파일을 복사하고 `.backup` 목록을 남기며 `base_backup` 으로 증분, `RESTORE … AS` 로 다른 이름에 복원한다. 모니터링은 `system.metrics`(현재 값)/`events`(누적)/`asynchronous_metrics`(주기 계산) 와 `*_log` 히스토리, 그리고 `<prometheus>` 엔드포인트다.

## 핵심 개념

### 사용자, 역할, 권한
- `CREATE USER analyst IDENTIFIED WITH sha256_password BY '…'` → `system.users.storage = local_directory`. `default` 사용자는 `users_xml` 이라 `ALTER USER default` 는 `Code: 495 ACCESS_STORAGE_READONLY`. `SHOW ACCESS` 가 전체 접근 개체를 DDL 로 보여 준다.
- 권한 없는 조회는 `Code: 497`. 열 단위 `GRANT SELECT(region, amount) ON db.t TO reader` 가 되고, 역할을 `GRANT reader TO analyst` 하면 **새 세션부터** 기본 역할로 켜진다(기존 세션은 `currentRoles()` 가 비어 있다). 부분 `REVOKE SELECT(secret)` 는 `SHOW GRANTS` 에 별도 REVOKE 행으로 남는다.
- 행 정책: `CREATE ROW POLICY … FOR SELECT USING region = 'kr' TO analyst`. 정책이 하나도 안 걸린 사용자는 **전부** 본다. permissive 끼리는 OR, `AS RESTRICTIVE` 는 AND. 역할에 건 정책도 적용된다. `system.row_policies`.
- 설정 프로필: `SETTINGS max_memory_usage = 1e8 MIN 5e7 MAX 2e8, max_threads = 2 READONLY` → 범위 밖/READONLY 변경은 `452 SETTING_CONSTRAINT_VIOLATION`. `readonly = 1` 은 쓰기와 설정 변경 모두 `164 READONLY`, `readonly = 2` 는 쓰기만 막고 설정 변경은 허용. 권한 검사가 readonly 검사보다 먼저라 INSERT 권한이 없으면 497 이 먼저 나온다. `system.settings_profile_elements`.
- 쿼터: `CREATE QUOTA q KEYED BY user_name FOR INTERVAL 1 HOUR MAX queries = 3 TO analyst` → 넘으면 `201 QUOTA_EXCEEDED`, `system.quotas_usage` 에 `queries/max_queries/errors`. 간격은 벽시계 기준으로 정렬된다("Interval will end at 08:00:00"). 클라이언트 초기화 쿼리도 센다.

### BACKUP / RESTORE
- 대상 디스크는 서버 설정 `backups.allowed_disk`/`allowed_path` 에 있어야 한다(`config/main/learn.xml` 의 `backups` 디스크 = `/backups/`). `BACKUP TABLE db.t TO Disk('backups', 'x.zip')` 은 zip 하나, 디렉터리 이름이면 폴더(`.backup` XML 목록 + `metadata/*.sql` + `data/<db>/<table>/<part>/…`). 결과 행은 `(id, status)`, `system.backups`/`system.backup_log`.
- `SETTINGS base_backup = Disk(…)` 로 증분: 새 파트(`all_2_2_0`) 만 들어가고 복원 때 base 를 함께 읽는다. `RESTORE TABLE db.t AS db.t2`, `RESTORE DATABASE db AS db2`. 비어 있지 않은 테이블엔 `608` 로 거부, `allow_non_empty_tables = 1` 이면 **추가**(덮어쓰기 아님) 된다.
- `ASYNC` 는 `CREATING_BACKUP` 을 바로 돌려주고, 그동안 다른 백업은 `587`(`backups.allow_concurrent_backups` 기본 끔). `TO S3(endpoint, key, secret)` 도 같고 `system.backups.name` 엔 자격 증명이 `[HIDDEN]`.
- 접근 개체는 `BACKUP TABLE system.users`(roles/row_policies/quotas/settings_profiles 도) 로 백업하고 복원하면 역할 부여까지 돌아온다.

### 모니터링
- `system.metrics` 는 지금 값(`Query`, `MemoryTracking`, `PartsActive`), `system.events` 는 서버 시작 후 누적(`SelectQuery`, `FailedQuery`), `system.asynchronous_metrics` 는 주기 계산(`Uptime`, `MemoryResident`, `TotalPartsOfMergeTreeTables`, `MaxPartCountForPartition`, `ReplicasMaxQueueSize`). 히스토리는 `system.metric_log`/`asynchronous_metric_log`/`error_log`, 서버 로그는 `system.text_log`, 오류 누적은 `system.errors`.
- `<prometheus><port>9363</port><metrics>…<events>…<asynchronous_metrics>…<errors>` 를 켜면 `/metrics` 에 `ClickHouseMetrics_*`, `ClickHouseProfileEvents_*`, `ClickHouseAsyncMetrics_*`, `ClickHouseErrorMetric_*`(이 환경 `127.0.0.1:19363`).
- `system.server_settings.changeable_without_restart`: `max_concurrent_queries` Yes, `background_pool_size` IncreaseOnly, `max_connections` No. 바꾼 뒤 `SYSTEM RELOAD CONFIG`.

### SYSTEM / 파트 운영
- `SYSTEM STOP MERGES t` 중엔 파트가 쌓이고 `OPTIMIZE FINAL` 은 `236 ABORTED`. `DETACH TABLE` 은 메타데이터를 남긴 채 떼고(`60 UNKNOWN_TABLE`) `ATTACH TABLE` 로 복귀. `ALTER TABLE … DETACH PARTITION` 은 `system.detached_parts` 로 보이고 `ATTACH PARTITION` 으로 복귀. `ALTER TABLE … FREEZE WITH NAME` 은 `shadow/<name>/` 에 하드링크 스냅샷을 만든다(`SYSTEM UNFREEZE` 는 기본 꺼져 `344`).

### StarRocks 와 다른 점 (17장 비교 테스트)
- 같은 키 두 번 INSERT: ClickHouse `ReplacingMergeTree` 는 머지 전까지 둘 다 보이고 `FINAL` 이 필요하지만, StarRocks `PRIMARY KEY` 테이블은 바로 한 행이다.
- NULL: ClickHouse 열은 기본 NOT NULL 이라 `INSERT (1, NULL)` 이 기본값 `''` 로 들어가고(`input_format_null_as_default`), StarRocks 열은 기본 nullable 이라 NULL 그대로다.
- 고유 개수: ClickHouse `uniq`(근사)/`uniqExact`, StarRocks `count(distinct)`(정확)/`approx_count_distinct`.

## 헷갈렸던 점 / 함정
- 역할을 부여해도 이미 열린 세션에는 적용되지 않는다. 테스트/앱에서 연결을 다시 만들어야 한다.
- `RESTORE … allow_non_empty_tables` 는 덮어쓰기가 아니라 추가다. 되돌리기는 새 이름으로 복원한 뒤 교체(`EXCHANGE TABLES`) 가 안전하다.
- `BACKUP ALL` 은 `information_schema` 까지 포함하므로 `EXCEPT DATABASE` 로 뺀다. 여러 BACKUP 을 나란히 던지면 587.

## 오해 → 실제
- 오해: READONLY 로 고정한 설정을 바꾸면 `164 READONLY`. → 실제: `452 SETTING_CONSTRAINT_VIOLATION`(제약 위반) 이고 164 는 프로필 `readonly = 1/2` 일 때다.
- 오해: `readonly = 1` 사용자의 INSERT 는 164. → 실제: INSERT 권한이 없으면 497 이 먼저다(권한 검사가 앞선다). 권한을 주면 164.

## 대응 테스트
- [tests/test_17_operations.py](../tests/test_17_operations.py) (StarRocks 비교는 `127.0.0.1:19030` 이 없으면 skip)

## 참고
- 접근 제어: https://clickhouse.com/docs/operations/access-rights , GRANT: https://clickhouse.com/docs/sql-reference/statements/grant , ROW POLICY: https://clickhouse.com/docs/sql-reference/statements/create/row-policy
- 설정 제약: https://clickhouse.com/docs/operations/settings/constraints-on-settings , readonly: https://clickhouse.com/docs/operations/settings/permissions-for-queries , QUOTA: https://clickhouse.com/docs/operations/quotas
- BACKUP/RESTORE: https://clickhouse.com/docs/operations/backup
- 모니터링/Prometheus: https://clickhouse.com/docs/operations/monitoring , https://clickhouse.com/docs/operations/server-configuration-parameters/settings#prometheus
- system 테이블: https://clickhouse.com/docs/operations/system-tables/metrics , https://clickhouse.com/docs/operations/system-tables/events , https://clickhouse.com/docs/operations/system-tables/asynchronous_metrics
- SYSTEM: https://clickhouse.com/docs/sql-reference/statements/system , FREEZE: https://clickhouse.com/docs/sql-reference/statements/alter/partition#freeze-partition
- StarRocks Primary Key 테이블: https://docs.starrocks.io/docs/table_design/table_types/primary_key_table/
