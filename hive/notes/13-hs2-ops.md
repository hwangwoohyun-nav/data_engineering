# 13. HiveServer2 운영: 세션, 설정, 로그, 인증

**한 줄 요약**: HS2 의 세션은 연결 하나(impyla 는 cursor 하나)이고 `SET` 은 그 안에서만 유효하며 보안 관련 키는 `hive.conf.restricted.list` 로 잠겨 있다. 오래 걸리는 쿼리는 `execute_async` 로 던지고 `status()`/`get_log()`(증분) 로 진행을 보며, 같은 커서는 `cancel_operation()`, 다른 세션은 같은 사용자일 때만 `KILL QUERY` 로 멈춘다. 인증 `NONE` 은 "PLAIN SASL 에 아무 비밀번호" 이고 실행 주체는 늘 HS2 프로세스 사용자다 (`doAs=false`).

## 핵심 개념
- **세션과 설정**: `SET k=v` 는 세션 범위 (08장). `hive.conf.restricted.list` 에 든 키(`hive.security.authorization.manager/enabled`, `hive.users.in.admin.role`, LDAP 설정, …) 는 `Cannot modify … at runtime`; 목록 자체도 못 바꾼다. `SHOW CONF 'k'` 는 (기본값, 타입, 설명). 서버 한도: `hive.server2.thrift.max.worker.threads=500`(동시 연결), `hive.server2.idle.session.timeout=4h`. `SET hive.session.id`/`hive.query.id` 로 현재 세션/쿼리 ID.
- **Web UI (`:10002`)**: `/hiveserver2.jsp` 에 Active Sessions(사용자/IP/작업 수, 세션 ID 는 안 보임, `Total number of sessions: N`), Open Queries, 최근 닫힌 쿼리 25개(상태·지연·`/query_page.html?operationId=` 드릴다운). `/conf` 는 전체 설정(JDBC 비밀번호는 가림), `/stacks` 는 스레드 덤프, `/jmx` 는 JVM 빈 (HS2 메트릭은 `hive.server2.metrics.enabled=true` 여야 생긴다), `/logs/`.
- **비동기 실행** (impyla): `cur.execute_async(sql)` → `cur.status()` 가 `RUNNING_STATE` → `FINISHED_STATE`/`CANCELED_STATE`. `cur.get_log()` 는 **증분**(새 줄이 없으면 `""`) 이고 `Compiling/Executing command(queryId=…)`, `Query ID = …`, Tez 진행(`Map 1: 0/1`), `Completed executing` 이 온다. 로그 양은 `hive.server2.logging.operation.level`: `NONE`(0줄) < `EXECUTION`(기본, 6줄쯤) < `PERFORMANCE` < `VERBOSE`(`opType=EXECUTE_STATEMENT, sessionId=…` 등).
- **멈추기**: 같은 커서는 `cur.cancel_operation()` (즉시, 이후 `status()` 는 `Operation state is not available`, 커서는 재사용 가능). 다른 세션은 `KILL QUERY '<query id>'` — **같은 사용자**(또는 admin) 만 가능, 다른 사용자는 `No privilege to kill query id`. 대상은 `CANCELED_STATE` 가 되고 `fetchall()` 은 `Expected states: [RUNNING, FINISHED], but found CANCELED`.
- **인증** (`hive.server2.authentication=NONE`): 클라이언트는 `auth_mechanism="PLAIN"` 에 아무 사용자/비밀번호(빈 비밀번호만 거부, 00장). `LDAP` 도 클라이언트 쪽에선 같은 PLAIN SASL 이라 통과한다. `NOSASL` 은 SASL 서버에 raw Thrift 를 보내 `TSocket read 0 bytes` 로 끊긴다. `logged_in_user()` 는 준 이름, `current_user()` 는 `hive`(`hive.server2.enable.doAs=false`). CUSTOM/LDAP/KERBEROS 는 서버 재시작이 필요해 노트만: `hive.server2.custom.authentication.class`, `hive.server2.authentication.ldap.url`.
- **권한**: `hive.security.authorization.enabled=false` 가 기본이라 아무나 읽는다. 그래도 manager 는 `SQLStdHiveAuthorizerFactory` 라 역할 명령이 동작한다: `SHOW CURRENT ROLES`=public, `SHOW ROLES`/`CREATE ROLE`/`SET ROLE admin` 은 admin(`hive.users.in.admin.role`, 서버 설정) 필요, `GRANT SELECT ON TABLE t TO USER x` 는 기록만 되고 `SHOW GRANT USER x` 는 본인/admin 만.

## 헷갈렸던 점 / 함정
- **`KILL QUERY` 는 YARN 에 자식 잡을 죽이러 간다.** YARN RM 이 없는 로컬 Tez 에서는 RM 연결 재시도로 1분 넘게 블록되고 그 뒤에야 취소한다. 죽이는 세션에서 `yarn.resourcemanager.connect.max-wait.ms=1000`, `ipc.client.connect.max.retries=1` 등을 SET 하면 몇 초 안에 돌아온다.
- 같은 커서로 다른 문장(`SET` 포함) 을 실행하면 진행 중이던 비동기 작업의 핸들이 닫힌다 (`Invalid OperationHandle`). 진행 확인은 그 커서로만, 다른 일은 다른 연결로.
- `get_log()` 를 두 번 부르면 두 번째는 비어 있다. 전체가 필요하면 이어 붙인다.
- NOSASL 로 붙으면 impyla 가 응답을 기다리며 멈출 수 있으므로 `timeout=` 을 준다.

## 오해 → 실제
- **오해**: `hive.conf.restricted.list` 에 자기 자신도 들어 있다.
  **실제**: 목록엔 없지만 암묵적으로 보호된다. `test_restricted_settings_and_show_conf`.
- **오해**: Web UI 세션 표에 세션 ID 가 나온다.
  **실제**: 사용자/IP/작업 수만. `test_sessions_show_up_in_web_ui`.
- **오해**: `KILL QUERY` 는 바로 돌아온다.
  **실제**: YARN 재시도로 블록 (설정으로 단축). `test_kill_query_from_another_session`.
- **오해**: `/jmx` 에 HS2 세션 메트릭이 있다.
  **실제**: 메트릭이 꺼져 있어 JVM 빈만. `test_sessions_show_up_in_web_ui`.
- (맞은 예측) restricted SET 거부, `SHOW CONF`, get_log 증분, cancel 즉시, 다른 사용자 KILL 거부, NONE 인증은 PLAIN 아무 비밀번호, 권한 검사 꺼짐.

## 대응 테스트
- [tests/test_13_hs2_ops.py](../tests/test_13_hs2_ops.py)

## 참고
- HS2 설정/인증: https://cwiki.apache.org/confluence/display/Hive/Setting+Up+HiveServer2 , 설정 키: https://cwiki.apache.org/confluence/display/Hive/Configuration+Properties#ConfigurationProperties-HiveServer2
- Web UI: https://cwiki.apache.org/confluence/display/Hive/Setting+Up+HiveServer2#SettingUpHiveServer2-WebUIforHiveServer2 , KILL QUERY: https://cwiki.apache.org/confluence/display/Hive/LanguageManual+DDL#LanguageManualDDL-KillQuery
- SQL 표준 권한: https://cwiki.apache.org/confluence/display/Hive/SQL+Standard+Based+Hive+Authorization
- impyla 커서 API (`execute_async`/`status`/`get_log`/`cancel_operation`): https://github.com/cloudera/impyla/blob/master/impala/hiveserver2.py
