# 11. data stream, ILM, rollover

**한 줄 요약**: 시계열(로그/이벤트) 데이터는 **data stream** 하나에 쓰고, 뒤에서는 `.ds-<이름>-<날짜>-<세대>` **backing index** 들이 rollover 로 바뀐다. 쓰기는 항상 최신 세대로, 읽기는 전부로. **ILM** 정책이 "N건/크기/나이에 rollover → 일정 나이에 warm/delete" 를 자동으로 돌린다.

## 핵심 개념

- **data stream 만들기**: `data_stream: {}` 가 있는 index template(패턴이 스트림 이름과 맞아야) → `create_data_stream`. `@timestamp`(date) 매핑은 자동으로 들어가고 문서마다 **필수**(없으면 400). `generation` 이 세대 번호.
- **append-only**: 스트림 이름으로의 쓰기는 `op_type: create` 만 허용 (`index` 는 400). `update`/`delete` 를 id 로 하려면 그 문서가 있는 **backing index 이름** 으로 직접 한다(검색 hit 의 `_index`). `_update_by_query`/`_delete_by_query` 는 스트림 이름으로 바로 된다.
- **rollover**: `indices.rollover(alias=스트림, conditions={max_docs/max_age/max_primary_shard_size...})`. 조건 미달이면 `rolled_over: false` 로 평가 결과만 돌려준다. 성공하면 `-000002` 가 생기고 generation 이 오른다. 옛 backing index 는 계속 검색되며 자동으로 읽기 전용이 되진 않는다. 가장 오래된 backing index 는 `indices.delete` 로 지울 수 있지만 **현재 쓰기 인덱스는 못 지운다**.
- **ILM**: `ilm.put_lifecycle(policy={"phases": {"hot": {"actions": {"rollover": {...}}}, "warm": {...}, "delete": {"min_age": ..., "actions": {"delete": {}}}}})`. 인덱스 설정 `index.lifecycle.name` 으로 연결(템플릿에 넣는다). `min_age` 는 **rollover 시점** 기준. ILM 은 `indices.lifecycle.poll_interval`(기본 10분) 마다 조건을 본다 → 관찰 땐 1s 로 줄이고 되돌린다. `ilm.explain_lifecycle(index=)` 가 `phase/action/step` 을 보여 준다 (갓 만든 인덱스는 `new` 단계, 쓰기 인덱스는 hot 의 `check-rollover-ready` 에서 대기).
- 관찰: rollover `max_docs: 2` + delete `min_age: 0ms` 정책에서 문서 2건 → 수 초 뒤 000002 생성 → 000001 삭제 → 스트림의 count 0.

## 실습 순서

1. 템플릿 + 스트림 생성, backing index 이름 정규식, `@timestamp` 누락/`index` op 거부, `create` 성공, backing index 로 update/delete.
2. 수동 rollover: 조건 미달 → 조건 충족 → 새 쓰기가 000002 로, 옛 인덱스 검색/삭제.
3. ILM 정책 → poll_interval 1s → 2건 → rollover/delete 자동 관찰 → explain.

## 헷갈렸던 점 / 함정

- `rollover` 의 첫 인자 이름이 클라이언트에선 `alias=` 다 (alias 기반 rollover 에서 온 이름). data stream 이름을 넣는다.
- `min_age: 0ms` 인 delete 단계는 "rollover 되자마자 삭제" 라 실습용이다. 운영에선 `wait_for_snapshot` 액션을 delete 앞에 두기도 한다.
- `poll_interval` 을 줄인 채 두면 클러스터가 바빠진다. 테스트는 finally 로 되돌린다.
- 스트림 이름으로 `es.index(id=...)` 를 쓰면 400. 클라이언트에서 `op_type="create"` 또는 `es.create` 를 쓴다. bulk 는 `_op_type: "create"`.

## 오해 → 실제

- **오해**: `index.lifecycle.name` 이 붙은 인덱스는 만들자마자 `explain` 에서 `phase: hot` 이다.
  **실제**: 첫 ILM poll 전까지 `phase: new` 다. poll 이 돌아야 hot 으로 들어간다. `test_ilm_rollover_then_delete`.

## 스스로 답해볼 질문

- data stream 에 문서를 update 하면? → 스트림 이름으론 400. backing index 로 직접 (`test_data_stream_basics_and_constraints`).
- rollover 하면 쓰기가 어디로 가나? → 새 세대(`-000002`). 읽기는 전 세대 (`test_manual_rollover`).
- ILM 이 바로 안 도는 이유는? → `poll_interval` 10분 (`test_ilm_rollover_then_delete`).

## 대응 테스트

- [tests/test_11_datastream_ilm.py](../tests/test_11_datastream_ilm.py)

## 참고

- Data streams: https://www.elastic.co/docs/manage-data/data-store/data-streams
- data stream 설정/사용 (create 만, backing index 로 update): https://www.elastic.co/docs/manage-data/data-store/data-streams/use-data-stream
- Rollover API: https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-indices-rollover
- ILM 개요와 phase: https://www.elastic.co/docs/manage-data/lifecycle/index-lifecycle-management
- ILM explain API: https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-ilm-explain-lifecycle
- `indices.lifecycle.poll_interval`: https://www.elastic.co/docs/reference/elasticsearch/configuration-reference/index-lifecycle-management-settings
