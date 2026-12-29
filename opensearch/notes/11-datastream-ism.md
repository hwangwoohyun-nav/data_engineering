# 11. data stream, ISM(Index State Management), rollover

**한 줄 요약**: 시계열 로그는 data stream(이름 하나, 뒤에 `.ds-<name>-00000N` backing index, `@timestamp` 필수, `create` 만 허용, 쓰기는 최신 index·읽기는 전체) 으로 받고, 크기/나이 조건에 따라 **rollover** 로 새 backing index 를 연다. 인덱스의 생애(hot → warm → delete) 는 ISM 정책(states/actions/transitions) 이 잡 스케줄러로 자동 진행하며 `ism_template` 으로 패턴에 맞는 새 인덱스에 자동 적용된다. Elasticsearch 의 ILM 에 해당하지만 상태 기계를 직접 쓰는 방식이고 전부 무료다.

## 핵심 개념

- **data stream**: index template 에 `data_stream: {}` 를 두고 `create_data_stream`. `get_data_stream` 에 `timestamp_field: @timestamp`, `generation`, `indices`, `template`. `@timestamp` 없는 문서는 `mapper_parsing_exception`, `id` 를 지정한 index(=op_type index) 나 data stream 이름으로의 update 는 "only write ops with an op_type of create are allowed" 로 거부(backing index 에 직접은 가능). backing index 는 `hidden: true`. data stream 삭제 = backing index 전부 삭제.
- **rollover**: `indices.rollover(alias=<data stream 또는 write alias>, conditions={max_docs|max_age|max_size|max_primary_shard_size})` → 조건 중 하나라도 참이면 `rolled_over: true`, 새 index 가 write 대상. 조건 미달이면 `false`. 응답 `conditions` 에 조건별 판정. 일반 인덱스는 `is_write_index: true` alias 와 `-000001` 접미사 이름이 필요하다.
- **ISM 정책**: `PUT _plugins/_ism/policies/<id>` 에 `policy: {default_state, states: [{name, actions: [...], transitions: [{state_name, conditions: {min_index_age|min_doc_count|min_size|cron}}]}], ism_template: [{index_patterns, priority}]}`. 액션: `rollover`(인덱스 설정 `plugins.index_state_management.rollover_alias` 필요), `replica_count`, `read_only`, `force_merge`, `shrink`, `snapshot`, `delete`, `notification`, `allocation`, … 잡이 돌 때마다 한 단계(초기화 → 액션 → 전이) 씩 진행한다. 기본 잡 주기 `plugins.index_state_management.job_interval` 5분 + `jitter` 0.6 → 실습은 최솟값 1분 / jitter 0.
- **explain**: `GET _plugins/_ism/explain/<index>` 에 `policy_id`, `state`, `action`, `step`(`step_status: condition_not_met` 등), `info.message`, `rolled_over`, `transition_to`. 정책 연결 정보는 인덱스 설정이 아니라 ISM 메타데이터(`.opendistro-ism-config`) 에 있어서 `get_settings` 엔 `rollover_alias` 만 보인다.
- **자동 적용과 수동 add/remove**: `ism_template` 패턴에 맞는 인덱스가 생기면 수백 ms 뒤 **비동기로** 연결된다(rollover 로 생긴 새 인덱스도). `POST _plugins/_ism/remove/<index>` / `add/<index> {policy_id}` 도 응답은 `updated_indices: 1` 이지만 explain 반영은 비동기. 정책을 바꾸면 기존 인덱스는 `change_policy` 를 거쳐야 한다.
- 테스트 흐름(약 6분): hot(rollover `min_doc_count: 2`) → 문서 2건 → 잡이 rollover 로 `-000002` 생성(write alias 이동) → `min_index_age 1s` 로 warm 전이 → `replica_count 0` → `min_index_age 5s` 로 delete 전이 → 인덱스 삭제. 새 인덱스는 hot 에 남는다.

## 헷갈렸던 점 / 함정

- 잡 주기 최솟값이 1분이라 단계가 5개면 5분 이상 걸린다. 테스트는 단계마다 `wait_for` 150~300초.
- `min_index_age` 는 인덱스 생성 시각 기준이므로 1s/5s 는 "다음 잡 때 바로" 라는 뜻이다.
- 실패한 잡은 `retry_info.consumed_retries` 가 오르고 기본 3회 뒤 `failed: true` 로 멈춘다 → `retry` API.

## 오해 → 실제

- **오해**: `ism_template` 이 있으면 인덱스 생성 응답이 돌아올 때 이미 정책이 연결돼 explain 에 보일 것이다.
  **실제**: 생성 직후엔 `None`, 약 0.5초 뒤 연결된다(클러스터 상태 변경 리스너가 비동기로 메타데이터를 쓴다). `test_ism_policy_lifecycle`.
- **오해**: `remove` 응답(`updated_indices: 1`) 뒤 바로 explain 의 `policy_id` 가 `None` 일 것이다.
  **실제**: 이것도 비동기라 `wait_for` 가 필요하다. `test_ism_policy_lifecycle`.
- **오해**: 정책 연결은 인덱스 설정 `index.plugins.index_state_management.policy_id` 로 보일 것이다.
  **실제**: 설정엔 `rollover_alias` 만 있고 policy_id 는 ISM 메타데이터에만 있다(explain 의 키 이름이 설정처럼 생겼을 뿐). `test_ism_policy_lifecycle`.

## 스스로 답해볼 질문

- data stream 에 id 를 주고 색인하면? → 거부. `create` 만, id 는 자동 (`test_data_stream_basics`).
- rollover 뒤 옛 backing index 는 검색되나? → 된다. 쓰기만 새 index 로 (`test_data_stream_basics`).

## 대응 테스트

- [tests/test_11_datastream_ism.py](../tests/test_11_datastream_ism.py)

## 참고

- data stream: https://docs.opensearch.org/latest/im-plugin/data-streams/
- rollover API: https://docs.opensearch.org/latest/api-reference/index-apis/rollover/
- ISM 개요/정책: https://docs.opensearch.org/latest/im-plugin/ism/index/ , https://docs.opensearch.org/latest/im-plugin/ism/policies/
- ISM API(explain/add/remove/retry): https://docs.opensearch.org/latest/im-plugin/ism/api/
- ISM 설정(job_interval): https://docs.opensearch.org/latest/im-plugin/ism/settings/
