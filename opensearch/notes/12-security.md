# 12. 보안 플러그인: 사용자, 역할, DLS/FLS

**한 줄 요약**: 보안 플러그인은 "사용자(인증) → backend role → 역할 매핑 → 역할(권한)" 의 두 단계 매핑이다. 역할은 클러스터 권한과 인덱스 패턴별 권한(액션 그룹) 에 **DLS(문서 필터)/FLS(필드 제외)/field masking(값 해시)** 을 얹을 수 있고, 전부 `_plugins/_security/api` REST 로 만들며 즉시 반영된다. 권한이 없으면 `403 security_exception: no permissions for [액션명]` 으로 어떤 액션이 막혔는지 알려 준다.

## 핵심 개념

- **데모 설정의 구조**: 내부 사용자(`admin`, `kibanaserver`, `kibanaro`, `readall`, `logstash`, `snapshotrestore`, …) 는 `internalusers` 에 해시(bcrypt, API 로는 안 보임) 로 저장. `admin` 은 사용자 이름이 아니라 **backend_role `admin` → rolesmapping `all_access`** 로 권한을 받는다. 역할은 `reserved`(API 로 수정 불가) 와 `static`(코드에 내장) 플래그를 갖는다. `securityconfig` 의 `authc` 에 basic(internal)/ldap/jwt/proxy/clientcert/kerberos 도메인이 있고 basic 만 켜져 있다. `_plugins/_security/health` 가 `mode: strict`.
- **액션 그룹**: 권한 문자열(`indices:data/read/search*`) 을 묶은 이름. `read`(`indices:data/read*`), `write`(`indices:data/write*`), `crud`, `search`, `get`, `index`, `manage_aliases`, `cluster_monitor`(`cluster:monitor/*`), `cluster_composite_ops(_ro)`(bulk/mget/msearch/scroll 같은 복합 연산) 등.
- **역할 만들기**: `PUT roles/<name>` 에 `cluster_permissions`, `index_permissions: [{index_patterns, allowed_actions, dls, fls, masked_fields}]`, `tenant_permissions`. `PUT rolesmapping/<name>` 에 `users`/`backend_roles`/`hosts`. `PUT internalusers/<name>` 에 `password`/`backend_roles`/`attributes`(DLS 에서 `${attr.internal.team}` 으로 치환 가능). `PATCH` 는 JSON patch (opensearch-py 의 `http` 헬퍼엔 patch 가 없어 `transport.perform_request("PATCH", …)`).
- **권한 검사**: 루트 `GET /`(`cluster:monitor/main`) 와 `cluster.health`(`cluster:monitor/health`) 도 각각 권한이 필요하다. 인덱스 패턴 밖은 읽기도 403, 와일드카드 검색은 패턴 밖 인덱스가 하나라도 걸리면 403(기본 `do_not_fail_on_forbidden: false`). **단건 `index()` 도 서버 안에서 bulk 로 실행되므로** 인덱스 `write` 외에 클러스터 `cluster_composite_ops`(`indices:data/write/bulk*`) 가 없으면 `no permissions for [indices:data/write/bulk]`.
- **DLS/FLS/masking**: DLS 는 역할의 `dls`(쿼리 DSL 문자열) 로 문서를 거른다 → search/get/count/집계 모두 그 안에서만. FLS `["~secret"]` 은 필드를 빼고(`~` 는 제외, 없으면 포함 목록), 뺀 필드는 검색 조건으로도 안 보인다. `masked_fields` 는 값을 SHA-256 hex(64자) 로 바꿔 돌려주되 같은 값은 같은 해시라 그룹화/조인은 된다. 사용자는 이 처리를 알 수 없다(응답에 표시 없음). 여러 역할이 겹치면 DLS 는 OR, FLS 는 합집합이다.
- **핫리로드**: 역할/매핑/사용자 변경은 `.opendistro_security` 인덱스에 쓰이고 모든 노드에 즉시 반영된다 (새 세션 불필요). 사용자는 `PUT account {current_password, password}` 로 자기 비밀번호를 바꾼다. reserved 사용자/역할은 삭제·수정 403.
- 그 밖에: `authinfo`(나는 누구/어떤 역할), tenants(Dashboards 저장 객체 공간), 인증서 기반 admin(`kirk` 인증서로 `securityadmin.sh` 또는 REST), 감사 로그(`security-auditlog-*`).

## 헷갈렸던 점 / 함정

- 이전 실행이 남긴 rolesmapping 이 같은 backend_role 을 가리키면 새 사용자가 역할을 두 개 받는다. 테스트는 backend_role 이름에도 uuid 를 붙인다.
- `cluster_composite_ops_ro` 엔 `cluster:monitor/main` 이 없어 `client.info()` 가 403 이다. 클라이언트 연결 확인에 `info()` 를 쓰는 코드는 읽기 전용 사용자에게서 깨진다 → `cluster_monitor` 를 주거나 `health` 로 확인.
- 보안 API 응답 `status: CREATED/OK` 와 HTTP 상태를 둘 다 본다. 같은 PUT 이 두 번째는 `OK`(갱신).

## 오해 → 실제

- **오해**: 역할의 인덱스 권한에 `write` 를 주면 `index()` 가 될 것이다.
  **실제**: `no permissions for [indices:data/write/bulk]`. 단건 index 도 bulk 로 실행되어 클러스터 수준 `cluster_composite_ops` 가 필요하다. `test_role_change_hot_reload_and_password`.
- **오해**: `cluster_composite_ops_ro` 가 있으면 `GET /`(info) 는 될 것이다.
  **실제**: `cluster:monitor/main` 이 따로 필요하다. `test_user_identity_and_cluster_permissions`.

## 스스로 답해볼 질문

- 읽기 전용 사용자가 쓰기를 하면 어떤 오류인가? → 403 `security_exception`, 메시지에 막힌 액션 이름 (`test_index_permissions_read_only_and_pattern`).
- DLS 가 걸린 사용자에게 집계 결과는? → 필터된 문서만 센다. `count` 도 (`test_dls_fls_masking`).

## 대응 테스트

- [tests/test_12_security.py](../tests/test_12_security.py)

## 참고

- 보안 플러그인 개요 / 접근 제어: https://docs.opensearch.org/latest/security/access-control/index/
- 사용자와 역할, 매핑: https://docs.opensearch.org/latest/security/access-control/users-roles/
- 권한/액션 그룹 목록: https://docs.opensearch.org/latest/security/access-control/permissions/ , https://docs.opensearch.org/latest/security/access-control/default-action-groups/
- DLS: https://docs.opensearch.org/latest/security/access-control/document-level-security/ , FLS: https://docs.opensearch.org/latest/security/access-control/field-level-security/ , masking: https://docs.opensearch.org/latest/security/access-control/field-masking/
- REST API: https://docs.opensearch.org/latest/security/access-control/api/
- 데모 설정: https://docs.opensearch.org/latest/security/configuration/demo-configuration/
