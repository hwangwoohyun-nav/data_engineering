# 07. Dead letter, TTL, 길이 제한

**한 줄 요약**: 큐에서 "죽은"(만료·거부·길이 초과) 메시지는 버려지거나 **dead letter exchange(DLX)** 로 다시 publish 되며, 이력이 `x-death` 헤더에 쌓인다. TTL 은 큐 단위(`x-message-ttl`) 와 메시지 단위(`expiration`) 가 있는데 메시지 단위는 **큐 머리에 와야** 처리된다. `x-max-length` 는 기본으로 오래된 것부터 버리고(`drop-head`) `reject-publish` 면 confirm 의 **nack** 으로 거부를 알린다. TTL+DLX 조합이 지연 재시도 패턴이지만, consumer 의 reject 없이 TTL 만으로 도는 순환은 브로커가 끊는다.

## 핵심 개념
- **DLX**: 큐 인자 `x-dead-letter-exchange`(+ 선택 `x-dead-letter-routing-key`). 죽은 메시지는 속성(headers/content_type …) 을 유지한 채 그 exchange 로 publish 되고, routing key 는 지정한 것으로 바뀐다 (`test_queue_ttl_dead_letters_with_reason_expired`). 이유(`reason`) 는 `expired`/`rejected`/`maxlen`/`delivery_limit`.
- **`x-death` 헤더**: 배열. 항목 = `{queue, reason, exchange, routing-keys(원래 키), time, count}`. 같은 (queue, reason) 은 **항목 하나에 count 누적**, 가장 최근에 죽은 큐가 맨 앞. 요약 헤더 `x-first-death-{reason,queue,exchange}` 와 `x-last-death-*` (`test_x_death_accumulates_over_reject_cycles`).
- **메시지 expiration 은 머리에서만**: 뒤에 만료된 메시지가 있어도 `message_count` 에 남고, 머리로 올라올 때 버려진다 (`test_per_message_expiration_only_at_queue_head`). 큐 TTL 은 머리 여부와 무관하게 제때 제거. 둘 다 있으면 작은 쪽. 값은 밀리초 **문자열** (`expiration="300"`).
- **`x-message-ttl: 0`** 은 도착 즉시 받을 consumer 가 없으면 버린다. **`x-expires`** 는 큐가 일정 시간 "사용"(consumer/get/declare) 되지 않으면 큐 자체를 지운다 — publish 는 사용이 아니다 (`test_ttl_zero_and_queue_expires`).
- **길이 제한**: `x-max-length`/`x-max-length-bytes`. 기본 `x-overflow=drop-head` 는 오래된 메시지를 버리고(DLX 가 있으면 reason `maxlen`), `reject-publish` 는 새 메시지를 거부하고 confirm 모드 publisher 에 `Basic.Nack` 을 보낸다. 브로커는 ack/nack 을 `multiple` 로 묶는다: `Ack(2, multiple)` + `Nack(4, multiple)` (`test_max_length_overflow_modes`).
- **TTL + DLX = 지연 재시도**: 실패한 메시지를 `x-message-ttl` + `x-dead-letter-exchange=main` 인 대기 큐에 publish 하면 TTL 뒤 main 으로 돌아온다. 시도 횟수는 내 헤더(`x-attempt`) 로 세고 `x-death[0].queue` 로 어디서 왔는지 안다 (`test_delayed_retry_with_ttl_and_dlx`).
- **순환 감지**: 두 큐가 서로 DLX 이고 **reject 없이** TTL/maxlen 만으로 돌면 브로커가 메시지를 드롭한다 (`test_ttl_only_dead_letter_cycle_is_dropped`). consumer 의 reject 가 끼면 순환이 허용된다.
- **quorum 큐의 at-least-once dead-lettering**: 기본 at-most-once 는 DLX 쪽 큐가 받지 못하면 유실될 수 있다. `x-dead-letter-strategy=at-least-once` 는 `x-overflow=reject-publish` 가 필수인데, `drop-head` 와 같이 주면 오류 없이 **at-most-once 로 조용히 내려가고 로그에 warning** 만 남는다 (`test_quorum_dead_letter_strategy_at_least_once`).

## 헷갈렸던 점 / 함정
- "메시지 TTL 을 줬는데 큐 길이가 안 줄어든다" 의 원인은 대개 머리 규칙이다. 큐 TTL 을 쓰거나 consumer 가 읽게 한다.
- DLX 로 간 메시지의 routing key 는 바뀌지만 원래 키는 `x-death[].routing-keys` 에 있다.
- 지연 재시도 패턴에서 대기 큐 하나에 TTL 이 다른 메시지를 섞으면 머리 규칙 때문에 긴 TTL 이 짧은 TTL 을 막는다. TTL 마다 큐를 따로 만든다 (또는 delayed message exchange 플러그인).

## 오해 → 실제 (테스트로 확인)
- **오해**: TTL 만으로 두 큐를 왕복시켜도 `x-death` count 가 계속 쌓인다.
  **실제**: reject 없는 dead-letter 순환은 브로커가 감지해 메시지를 버린다. 1.5초 뒤 두 큐 모두 0건. (`test_ttl_only_dead_letter_cycle_is_dropped`)
- **오해**: `at-least-once` + `drop-head` 선언은 406 으로 거부된다.
  **실제**: 선언은 성공하고 at-most-once 로 fallback, 로그 warning 만. (`test_quorum_dead_letter_strategy_at_least_once`)
- **오해**: confirm 콜백은 publish 마다 Ack/Nack 프레임을 하나씩 받는다.
  **실제**: `multiple=True` 로 묶여 온다 (4건에 프레임 2개). (`test_max_length_overflow_modes`)
- 나머지(머리에서만 만료, drop-head 가 오래된 것부터, reject-publish 는 nack, x-death count 누적) 는 맞았다.

## 대응 테스트
- [tests/test_07_dlx_ttl_limits.py](../tests/test_07_dlx_ttl_limits.py)

## 참고
- Dead letter exchanges (x-death, 순환, at-least-once): https://www.rabbitmq.com/docs/dlx
- TTL (메시지/큐, 머리 규칙): https://www.rabbitmq.com/docs/ttl
- 큐 길이 제한/overflow: https://www.rabbitmq.com/docs/maxlength
