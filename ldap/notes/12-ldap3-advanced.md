# 12. ldap3 클라이언트 심화

**한 줄 요약**: ldap3 의 `Connection` 은 **client_strategy** 로 동작이 갈린다. `SYNC`(기본) 는 서버가 재시작되면 다음 연산에서 예외로 끝나고 `RESTARTABLE` 은 다시 열어 bind 까지 되풀이한다. `ASYNC`/`REUSABLE`(스레드 풀) 은 msgid 를 돌려주고 `get_response()` 로 받으며, `SAFE_SYNC` 는 `(status, result, response, request)` 튜플이라 `conn.result` 공유 상태를 안 쓴다. `ServerPool` 은 죽은 서버를 건너뛰고(FIRST/ROUND_ROBIN), 컨트롤/확장 연산은 OID + pyasn1 로 직접 만들 수 있으며, `MOCK_SYNC` 로 서버 없이 테스트한다.

## 핵심 개념

- **전략**: `SYNC` 연결은 서버 재시작 뒤 `LDAPSocketReceiveError`/`LDAPSocketOpenError`(`LDAPException` 하위) 로 죽는다 → 긴 수명 연결은 `RESTARTABLE`(`restartable_sleep_time`/`restartable_tries` 로 재시도; 이 레포의 세션 픽스처가 쓴다). `ASYNC` 는 `search()` 가 int msgid 를 돌려주고 `get_response(msgid)` 가 `(response, result)`. `REUSABLE` 은 `pool_size` 만큼 연결을 가진 스레드 안전 풀(worker 스레드에서 호출, 응답은 역시 `get_response`). `SAFE_SYNC` 는 스레드 안전 동기 호출로 4-튜플 반환. `SAFE_RESTARTABLE` 도 있다.
- **ServerPool**: `ServerPool([dead, alive], FIRST, active=N, exhaust=False)` 는 `check_availability()`(TCP 연결) 로 산 서버를 고르고(`active` 는 시도 횟수/True 면 무한), 전부 죽으면 `LDAPServerPoolExhaustedError`. `ROUND_ROBIN` 은 연결마다 서버를 돌아가며 쓴다(`exhaust` 로 죽은 서버를 얼마나 제외할지).
- **타임아웃**: `Server(connect_timeout=)` 은 TCP 연결, `Connection(receive_timeout=)` 은 응답 대기 상한(초과하면 `LDAPSocketReceiveError: error receiving data: timed out`). `Server(get_info=SCHEMA)` 가 기본이라 `open()` 때 rootDSE+스키마 검색을 먼저 하므로, 응답 없는 서버 실험은 `get_info=NONE`. 서버 쪽 `olcIdleTimeout` 과 별개다.
- **추상화 계층**: `ObjectDef(["inetOrgPerson","posixAccount"], conn)` 가 스키마에서 속성을 읽고, `Reader(conn, odef, base, filter).search()` 는 형 변환된 Entry(`uidNumber.value` 가 `int`) 를 준다. `Writer.from_cursor(reader)` 로 바꿔 `e.attr = v` → `entry_commit_changes()`, `Writer(...).new(dn)` 으로 생성. 스키마 속성과 겹치는 별칭은 `odef -= "description"` 뒤 `AttrDef("description", key="memo")`. 스키마를 아는 연결(`get_info=ALL`) 은 일반 `search` 결과도 INTEGER 를 int 로 준다(이 레포의 헬퍼 결과가 `[42000]` 인 이유).
- **컨트롤/확장 연산 직접 구성**: `conn.extended("1.3.6.1.4.1.4203.1.11.3")`(whoami) 처럼 OID 로 보내면 `result["responseValue"]`. 컨트롤은 `(oid, criticality, value)` 튜플이고 value 는 pyasn1 `Sequence` 를 `encoder.encode()` 한 바이트(2696 페이지 컨트롤을 손으로 만들어 2건 + 쿠키 확인). 서버가 모르는 컨트롤은 critical 이면 `12 unavailableCriticalExtension`, 아니면 무시.
- **내보내기**: `conn.response_to_ldif()`(`version: 1` 로 시작)/`response_to_json()`, Entry 단위 `entry_to_ldif()/entry_to_json()`. 필터 값은 `escape_filter_chars()` 로 이스케이프(`*`→`\2a`).
- **MOCK_SYNC**: `Server("mock", get_info=OFFLINE_SLAPD_2_4)` + `client_strategy=MOCK_SYNC`, `conn.strategy.add_entry(dn, attrs)` 로 메모리 디렉터리를 만들어 bind/search 를 오프라인에서 검증. 엔트리는 Connection(전략) 마다 따로다. `userPassword` 가 bind 비밀번호.
- **예외 모드**: `raise_exceptions=True` 면 결과 코드가 `LDAPNoSuchObjectResult`, `LDAPAttributeOrValueExistsResult`, `LDAPInvalidCredentialsResult` 같은 `LDAPOperationResult` 하위 예외로 온다(0건 검색은 예외가 아니라 False). `auto_bind=True` 가 실패하면 기본은 `LDAPBindError` 지만 `raise_exceptions=True` 면 결과 코드 예외가 먼저 난다.
- **python-ldap 과의 차이**: python-ldap 은 libldap 바인딩(C 빌드 필요, 이 머신은 헤더가 없어 미설치) 으로 `ldap.conf`/SASL 메커니즘 전부를 쓰고 bytes 값을 돌려준다. ldap3 는 순수 파이썬이라 설치가 쉽고 스키마 기반 형 변환·추상화 계층·MOCK 이 있지만 SASL 은 EXTERNAL/DIGEST-MD5/GSSAPI(gssapi 패키지) 만 되고 referral 을 기본으로 따라간다(`auto_referrals=False`).

## 헷갈렸던 점 / 함정

- `LDAPAttributeOrValueExists` 가 아니라 `…Result` 접미사다.
- REUSABLE 풀의 `unbind()` 는 워커 스레드를 정리하지만 풀 자체를 끝내는 것이라 재사용 못 한다.
- `receive_timeout` 테스트는 응답을 안 보내는 소켓(listen 만) 으로 한다. `get_info` 를 끄지 않으면 `open()` 에서 먼저 걸린다.

## 오해 → 실제

- **오해**: 전부 죽은 ServerPool 은 `LDAPSocketOpenError`.
  **실제**: `LDAPServerPoolExhaustedError`. `test_server_pool_fails_over_and_round_robins`.
- **오해**: `raise_exceptions=True` + `auto_bind` 실패는 `LDAPBindError`.
  **실제**: `LDAPInvalidCredentialsResult`(raise_exceptions 가 없을 때만 LDAPBindError). `test_raise_exceptions_mode_maps_result_codes`.
- 맞은 예측: SYNC 는 재시작 뒤 예외/RESTARTABLE 재접속, ASYNC msgid, SAFE_SYNC 튜플, 풀 failover, receive_timeout, Reader int 변환, 손으로 만든 페이지 컨트롤, MOCK bind/search.

## 대응 테스트
- [tests/test_12_ldap3_advanced.py](../tests/test_12_ldap3_advanced.py)

## 참고
- ldap3 Connection strategies: https://ldap3.readthedocs.io/en/latest/connection.html
- ServerPool: https://ldap3.readthedocs.io/en/latest/server.html#server-pool
- Abstraction Layer: https://ldap3.readthedocs.io/en/latest/abstraction.html
- Mocking: https://ldap3.readthedocs.io/en/latest/mocking.html
- Exceptions: https://ldap3.readthedocs.io/en/latest/exceptions.html
