# 10. 가상 호스트, 사용자, 권한, 정책

**한 줄 요약**: **vhost** 는 브로커 안의 독립된 이름 공간(exchange/queue/정책이 따로) 이고 **사용자** 는 vhost 마다 `configure/write/read` 세 정규식으로 권한을 받는다. **정책(policy)** 은 이름 패턴에 맞는 큐/exchange 에 설정을 주입하는 운영자의 도구로, 큐 인자와 겹치면 TTL/길이 한도는 **작은 값**, DLX 는 **큐 인자** 가 이기고, operator policy 가 사용자 policy 위에 덧씌워진다. 토폴로지는 definitions JSON 으로 export/import 한다.

## 핵심 개념
- **vhost 격리**: 같은 이름의 큐가 vhost 마다 따로 있고 `amq.*` exchange 도 vhost 마다 생긴다 (`test_vhost_isolation`). 연결은 하나의 vhost 에만 붙는다.
- **접속 권한**: vhost 에 permission 이 없는 사용자는 `530 NOT_ALLOWED`(pika `ProbableAccessDeniedError`), 비밀번호 틀림은 `ProbableAuthenticationError` (`test_user_without_permission_cannot_open_vhost`).
- **세 정규식** (`test_configure_write_read_regex`):
  | 동작 | 검사 대상 |
  |---|---|
  | queue/exchange declare·delete | configure (이름) |
  | publish | write (exchange, default exchange 는 `amq.default` 라는 이름으로) |
  | consume/get/purge | read (큐) |
  | bind/unbind | write (큐) + read (exchange) |
  위반은 `403 ACCESS_REFUSED … access to queue/exchange … refused` 로 채널이 닫힌다.
- **topic 권한**: topic exchange 별로 routing key 정규식. publish 는 write, bind 는 read. `403 … write access to topic 'payments.created'` (`test_topic_permissions`).
- **policy**: `PUT /api/policies/<vhost>/<name> {pattern, apply-to(queues/exchanges/…), priority, definition}`. 매칭되는 큐의 `policy`/`effective_policy_definition` 에 보이고 **기존 큐에도 즉시** 적용·변경·해제된다. 큐 하나엔 **가장 높은 priority 의 정책 하나** 만 적용(병합 없음) (`test_policy_priority_and_operator_policy`).
- **policy vs 큐 인자** (`test_policy_vs_queue_argument`): `message-ttl`/`max-length` 는 둘 중 **작은 값**, `dead-letter-exchange` 는 **큐 인자** 가 우선. (정책이 인자를 "덮는다" 가 아니다.)
- **operator policy**: `PUT /api/operator-policies/…`. 사용자 정책과 **같이** 적용되며(`operator_policy` 필드) 겹치는 키는 더 제한적인 쪽. 운영자가 상한을 강제하는 용도.
- **사용자 태그**: 태그 없음 → 관리 API 전부 401. `management` → 자기 vhost 의 큐/overview 요약(노드 정보 없음), `users`/`nodes` 는 401. `monitoring` → 노드 통계. `administrator` → 전부 (`test_user_tags_and_management_api_scope`).
- **사용자 삭제 = 연결 종료**: 비밀번호 변경은 기존 연결을 안 끊지만 사용자를 지우면 그 연결이 닫힌다 (`test_deleting_user_closes_its_connections`). (권한 회수도 새 채널/작업부터 적용.)
- **definitions**: `GET /api/definitions[/<vhost>]` 는 exchange(내장 제외)/queue/binding/policy(+전체는 users 의 password_hash, vhosts, permissions) JSON. `POST` 로 다른 vhost 에 **additive** 로 import, 메시지는 포함 안 됨 (`test_definitions_export_import`). 토폴로지를 코드로 관리하는 기본 수단 (Terraform rabbitmq 프로바이더도 같은 API).

## 헷갈렸던 점 / 함정
- `write` 정규식에 default exchange 를 허용하려면 `amq.default` 를 넣어야 한다 (`""` 로는 못 쓴다).
- bind 가 두 권한(write 큐, read exchange) 을 다 보는 점. "publish 는 되는데 bind 가 403" 이면 read 쪽.
- 정책은 이름 패턴이라 큐 이름 규칙(접두어) 을 처음부터 정해 두는 게 운영의 핵심.
- 관리 API 호출은 매번 "authenticated successfully" 로그를 남긴다. 잦은 폴링은 로그 잡음.

## 오해 → 실제 (테스트로 확인)
- **오해**: `management` 태그 사용자가 권한 없는 vhost 를 조회하면 404.
  **실제**: 200 이 아닌 오류(이 환경에선 401) — 존재 여부를 숨긴다. (`test_user_tags_and_management_api_scope`)
- 나머지(530, configure/write/read 403, topic 403, TTL/길이는 작은 값·DLX 는 인자, operator 우선, 사용자 삭제 시 연결 종료) 는 맞았다.

## 대응 테스트
- [tests/test_10_vhosts_permissions_policies.py](../tests/test_10_vhosts_permissions_policies.py)

## 참고
- Virtual hosts: https://www.rabbitmq.com/docs/vhosts
- Access control (permissions, topic permissions, tags): https://www.rabbitmq.com/docs/access-control
- Policies (operator policies, 충돌 규칙): https://www.rabbitmq.com/docs/policies
- Definitions export/import: https://www.rabbitmq.com/docs/definitions
- 관리 HTTP API 레퍼런스: https://www.rabbitmq.com/docs/http-api-reference
