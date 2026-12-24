# 15. 운영: RBAC, 리소스 그룹, 시스템 뷰

**한 줄 요약**: 새 사용자는 아무것도 못 보고(`information_schema` 만), 권한은 **역할에 주고 역할을 사용자에게 준 뒤 활성화** 해야 효력이 생긴다(`SET ROLE` 또는 기본 역할, 새 세션도 기본 역할만 자동). 리소스 그룹은 분류자(user/db/query_type/source_ip)로 쿼리를 묶어 CPU 가중치·메모리·동시성·"큰 쿼리" 한도를 걸고, 세션 변수 `query_timeout`/`query_mem_limit` 은 쿼리 하나의 한도다. 클러스터 상태는 `SHOW PROC`, `information_schema.be_*`, `sys.*` 로 SQL 에서 본다.

## 핵심 개념
- **사용자와 역할**: `CREATE USER u IDENTIFIED BY 'pw'` 직후 `SHOW GRANTS FOR u` 는 비고, `current_role()` 은 `NONE`, `SHOW DATABASES` 에 `information_schema` 만 보인다. 조회하면 errno 5203 "Access denied; you need (at least one of) the SELECT privilege(s) on TABLE t ... Current role(s): NONE". `CREATE ROLE r; GRANT SELECT ON ALL TABLES IN DATABASE db TO ROLE r; GRANT r TO USER u` 까지 해도 **기존 세션은 물론 새 세션에서도 거부** 된다(`activate_all_roles_on_login=false`). `SET ROLE r` 로 세션에서 켜거나 `SET DEFAULT ROLE r TO u` 로 접속 때 자동 활성화. `REVOKE r FROM USER u` 는 열려 있는 세션에 즉시 적용.
- **권한의 입자**: 테이블 SELECT 만 있으면 INSERT 는 거부, 남에게 GRANT 하려면 `WITH GRANT OPTION`(없으면 "GRANT privilege(s) on SYSTEM"). `information_schema.tables` 도 권한대로 걸러진다. 권한 표는 `sys.grants_to_roles`/`sys.grants_to_users`(GRANTEE, OBJECT_TYPE, PRIVILEGE_TYPE, IS_GRANTABLE), 역할 상속은 `sys.role_edges`. 내장 역할: `root`, `db_admin`, `cluster_admin`, `user_admin`, `security_admin`, `public`(모두에게, 기본 권한 없음).
- **리소스 그룹**: `CREATE RESOURCE GROUP rg TO (user='u'), (db='d', query_type IN ('select')) WITH ('cpu_weight'='2', 'mem_limit'='20%', 'concurrency_limit'='1', 'big_query_scan_rows_limit'='1000000')`. 분류자는 조건이 많을수록 가중치가 커서(`weight=1.0` vs `11.1`) 먼저 맞는다. 기본 그룹 `default_wg`, `default_mv_wg`(MV 리프레시용). 세션 변수 `SET resource_group='rg'` 로 강제 지정. 큰 쿼리 한도를 넘으면 BE 가 쿼리를 끊는다("exceed big query scan_rows limit: current is 1048576 but limit is 1000000"). 어느 그룹에서 돌았는지는 쿼리 프로필(`resource_group: -> rg`) 과 `fe.audit.log` 의 `ResourceGroup=` 필드. `concurrency_limit` 은 쿼리 큐(`enable_query_queue_select`, 기본 false) 를 켜야 대기시킨다.
- **세션 변수 한도**: `query_timeout`(기본 300초, "Query reached its timeout of 1 seconds"), `query_mem_limit`(기본 0=무제한, 넘으면 "Memory of Query... exceed limit"). `SET` 은 세션, `SET GLOBAL` 은 이후 세션의 기본값.
- **상태 보기**: `SHOW PROC '/'` 의 `frontends`/`backends`/`dbs`/`transactions`/`compactions`/`current_queries`/`routine_loads`/`statistic`. `SHOW FRONTENDS`(Role LEADER, Alive, Version), `SHOW BACKENDS`(TabletNum, 용량, `StarletPort` 는 shared-data 만). `information_schema.be_configs`(BE 설정을 SQL 로), `be_metrics`(Prometheus 메트릭), `be_tablets`, `be_compactions`, `be_txns`, `be_threads`, `be_logs`. `SHOW TABLET FROM t` 는 복제본별 상태와 BE HTTP 의 meta/compaction URL. `sys.fe_locks`/`fe_memory_usage`.
- **백업 개념**: `CREATE REPOSITORY ... WITH BROKER/S3` 로 원격 저장소를 만들고 `BACKUP SNAPSHOT db.snap TO repo ON (t)` → `RESTORE`. 여기선 저장소가 없다(`SHOW REPOSITORIES` 빈 목록). shared-data 는 데이터가 이미 S3 에 있어 스냅샷 체계가 다르다.

## 헷갈렸던 점 / 함정
- "역할을 줬는데 왜 안 되지" 의 답은 거의 항상 활성화다. 접속만 다시 해도 안 된다. 기본 역할을 지정하거나 전역 `activate_all_roles_on_login=true`.
- 리소스 그룹의 `big_query_scan_rows_limit` 은 **테이블 스캔 행 수** 다. `TABLE(generate_series(...))` 같은 테이블 함수는 세지 않아 오류가 안 났다.
- BE 쪽에서 끊긴 오류(큰 쿼리 한도, 메모리 한도)는 pymysql 에서 errno 1064 `ProgrammingError` 로 오고, 권한 거부는 5203 `OperationalError` 다.
- 쿼리 프로필은 비동기로 쌓여 `ANALYZE PROFILE` 이 잠깐 "query not exists" 를 낸다(07장과 같은 함정).

## 오해 → 실제 (테스트로 확인)
- **오해**: `GRANT role TO USER` 뒤 새로 접속하면 역할이 활성화된다.
  **실제**: 새 세션도 거부. 기본 역할(`SET DEFAULT ROLE`) 이거나 `SET ROLE` 해야 한다. (`test_new_user_has_nothing_and_a_granted_role_is_inactive_until_activated`)
- **오해**: `big_query_scan_rows_limit` 이 걸린 그룹에서 `generate_series` 200만 행을 읽으면 끊긴다.
  **실제**: 안 끊긴다. 실제 테이블 200만 행 스캔에서만 끊겼다. (`test_resource_group_classifiers_and_big_query_limit`)

## 대응 테스트
- [tests/test_15_operations.py](../tests/test_15_operations.py)

## 참고
- 권한 관리: https://docs.starrocks.io/docs/administration/user_privs/authorization/User_privilege/
- 내장 역할: https://docs.starrocks.io/docs/administration/user_privs/authorization/built_in_roles/
- 리소스 그룹: https://docs.starrocks.io/docs/administration/management/resource_management/resource_group/
- SHOW PROC: https://docs.starrocks.io/docs/sql-reference/sql-statements/cluster-management/nodes_processes/SHOW_PROC/
- 백업/복원: https://docs.starrocks.io/docs/administration/management/Backup_and_restore/
