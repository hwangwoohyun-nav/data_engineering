# 02. Exchange 종류

**한 줄 요약**: exchange 는 **메시지를 어느 큐에 복사할지** 정하는 라우팅 규칙이다. direct(key 정확 일치), fanout(key 무시, 전부), topic(`.` 단어 + `*`/`#` 와일드카드), headers(헤더 값 매치). 한 메시지는 규칙에 걸린 **모든 큐에 복사본** 으로 들어가되 큐당 1번. exchange 끼리도 바인딩되고, 아무 데도 못 가는 메시지는 **alternate exchange** 로 보낼 수 있다.

## 핵심 개념
- **direct**: routing key 와 binding key 가 같으면 전달. 같은 key 로 묶인 큐가 여럿이면 **모두** 복사본을 받는다 — 큐끼리 나눠 갖는 "경쟁" 은 큐 하나를 여러 consumer 가 읽을 때 생긴다 (04장) (`test_direct_same_key_copies_to_every_bound_queue`).
- **fanout**: binding key 를 무시하고 바인딩된 모든 큐에 (`test_fanout_ignores_routing_key`).
- **topic**: key 는 `.` 로 나뉜 단어. `*` 는 **정확히 한 단어**, `#` 는 **0개 이상** 의 단어. 그래서 `a.#` 은 `a` 에 매치되지만 `a.*` 는 안 되고, `#` 은 빈 key 까지 전부, `*` 는 빈 key 에 안 된다. `a.#.c` 는 `a.c` 와 `a.x.y.c` 둘 다 (`test_topic_wildcards`). 겹치는 바인딩 여러 개가 걸려도 큐에는 1번 (`test_topic_overlapping_bindings_deliver_once`).
- **headers**: routing key 를 무시하고 메시지 `headers` 와 바인딩 arguments 를 비교. `x-match: all`(전부 일치) / `any`(하나라도). 값은 타입·대소문자까지 정확히. 메시지에 조건 외 헤더가 더 있어도 상관없다 (`test_headers_exchange_match_all_any`). `x-` 로 시작하는 헤더는 조건에서 **제외** 되므로 `all` + `x-kind` 만 주면 조건이 비어 전부 매치된다. 3.13+ 의 `all-with-x`/`any-with-x` 는 x- 헤더도 비교한다 (`test_headers_exchange_ignores_x_prefixed_unless_with_x`).
- **exchange → exchange 바인딩** (`exchange_bind(destination, source, routing_key)`): RabbitMQ 확장. topic 으로 걸러 fanout 으로 뿌리는 식의 토폴로지를 만든다 (`test_exchange_to_exchange_binding`).
- **alternate exchange**: exchange 선언 인자 `alternate-exchange`. 라우팅 안 된 메시지를 그쪽으로 보낸다. AE 가 받으면 **라우팅 성공** 으로 쳐서 `mandatory` 의 return 이 오지 않고, AE 도 못 받을 때만 return (`test_alternate_exchange_catches_unroutable`). "분실 메시지 수집 큐" 패턴.
- **내장 exchange**: `""`(default, direct, 큐 이름 = key), `amq.direct/fanout/topic/headers`, `amq.match`(headers 별칭). 전부 durable 이고 삭제 불가 (`test_builtin_exchanges`). 관리 API 의 `exchange_types` 엔 플러그인 타입(`x-federation-upstream`, `x-modulus-hash` 등) 도 보인다.

## 헷갈렸던 점 / 함정
- Kafka 의 "토픽" 과 RabbitMQ 의 "topic exchange" 는 다른 개념이다. RabbitMQ 의 topic 은 라우팅 패턴일 뿐이고 메시지는 결국 큐에 쌓인다.
- headers exchange 바인딩의 `x-match` 자체는 `x-` 로 시작하지만 특별 취급된다. 내 헤더 이름을 `x-` 로 시작하게 지으면 `all`/`any` 에서 조용히 무시된다.
- topic 의 단어 구분은 `.` 뿐이다. `*` 는 빈 단어에 매치되지 않으므로 `a..b` 같은 key 는 피한다.

## 오해 → 실제 (테스트로 확인)
- 이 장은 실행 전 예측(fanout 은 key 무시, `a.#` 은 `a` 에 매치·`a.*` 는 불일치, headers 는 `x-` 헤더 무시, AE 로 가면 return 없음) 이 모두 맞았다. 틀린 예측 없음.

## 대응 테스트
- [tests/test_02_exchanges.py](../tests/test_02_exchanges.py)

## 참고
- Exchange 와 라우팅: https://www.rabbitmq.com/tutorials/amqp-concepts#exchanges
- Topic 튜토리얼: https://www.rabbitmq.com/tutorials/tutorial-five-python
- Headers exchange (`all-with-x`): https://www.rabbitmq.com/docs/exchanges#headers
- Exchange-to-exchange 바인딩: https://www.rabbitmq.com/docs/e2e
- Alternate exchange: https://www.rabbitmq.com/docs/ae
