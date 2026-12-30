# 04. 배치

**한 줄 요약**: 배치는 여러 키를 **한 요청**으로 보내고 레코드마다 결과 코드를 따로 받는 API 다 (`batch_read`/`batch_operate`/`batch_remove`/`batch_apply`, 레코드별 다른 연산은 `batch_write(BatchRecords([...]))`). 왕복이 줄어 200 건 기준 몇 배 빠르지만 **트랜잭션이 아니고**(부분 실패), 같은 키의 순서조차 보장되지 않는다.

## 핵심 개념
- **결과 모양** (`test_batch_read_returns_per_record_results`): `BatchRecords.result` 는 배치 전체 코드(0 성공, -16 `BATCH_FAILED` 는 어떤 레코드가 실패했다는 표시, 9 타임아웃), `batch_records[i].result` 가 레코드별 코드. 없는 키는 레코드별 **2** 이고 예외가 아니다(전체도 0). `record` 는 `(key, meta, bins)` 또는 None, `key` 튜플엔 사용자 키와 digest 가 둘 다 있다. bin 목록을 주면 일부만, 빈 목록 `[]` 이면 meta 만(exists). 네임스페이스를 섞어도 된다. `respond_all_keys` 는 결과 모양을 바꾸지 않는다.
- **batch_operate** (`test_batch_operate_and_filter_expression`): 같은 연산 목록을 모든 키에. 쓰기 정책은 `policy_batch_write=`(ttl 등). 없는 키에 increment 는 생성, 읽기만 있으면 2. 정책 `expressions` 로 필터하면 안 맞는 레코드는 **27 FilteredOut**(서버 통계 `batch_sub_read_filtered_out`). 같은 키를 두 번 넣으면 두 번 적용된다.
- **batch_write 와 부분 실패** (`test_batch_write_mixed_and_partial_failure`): `BatchRecords([Write(key, ops, meta, policy), Read(key, ops|None, read_all_bins), Remove(key, policy), Apply(key, module, fn, args)])` — 평범한 list 는 `ParamError`. 입력 객체가 그 자리에서 채워져 돌아온다(`res is recs`). "없음"(2) 은 배치 실패로 치지 않아 전체 0, gen 불일치(3) 같은 진짜 오류가 있어야 -16. 실패한 레코드만 `message`/`in_doubt` 를 갖고 **나머지는 커밋된다** → 트랜잭션 아님(CE 엔 트랜잭션 자체가 없다).
- **같은 키 순서 비보장** (`test_same_key_twice_in_one_batch_is_not_ordered`): `Write(increment 100)` 뒤 `Read` 를 한 배치에 넣으면 100 번 중 약 20 번은 Read 가 0 을 본다. 서브 트랜잭션이 서비스 스레드에 병렬로 뿌려지기 때문. 최종 상태(100) 는 맞다. 한 키의 읽기-쓰기 순서가 필요하면 02장 `operate` 하나로.
- **타임아웃** (`test_batch_timeout_marks_every_record`): `total_timeout` 안에 못 끝나면 전체 9, 응답을 못 받은 레코드는 -15 `NO_RESPONSE`. 예외가 아니라 결과 코드로 온다.
- **성능** (`test_batch_is_much_faster_than_single_gets`): 로컬 단일 노드에서도 200 `get` 7ms 대 배치 1ms. 클러스터에선 클라이언트가 키를 노드별로 묶어 노드 수만큼만 왕복한다(10장). 서버는 `batch_index_*`(요청) 와 `batch_sub_*`(레코드) 통계로 센다.

## 헷갈렸던 점 / 함정
- `batch_write` 의 레코드별 정책은 종류마다 다르다: `Write` 는 gen/exists/ttl/key, `Read` 는 read_mode, `Remove` 는 generation. `batch_operate` 의 쓰기 정책은 `policy_batch_write=` 키워드다.
- 전체 `result == 0` 이라고 모두 찾았다는 뜻이 아니다. 없는 키(2) 와 필터 탈락(27) 은 전체 코드를 바꾸지 않으니 반드시 레코드별 `result` 를 본다.
- 같은 키를 한 배치에 여러 번 넣지 않는다. 순서가 필요하면 `operate`.
- 배치 크기 한도는 없지만(5000 건 11ms) 서버 `batch-max-requests`(기본 5000) 와 버퍼(`batch_index_huge_buffers`) 를 본다.

## 오해 → 실제 (테스트로 확인)
- **오해**: 레코드가 하나라도 없으면 배치 전체 `result` 가 -16 이 될 것이다.
  **실제**: "없음"(2) 은 실패로 치지 않아 전체는 0. gen 불일치 같은 오류가 있어야 -16. (`test_batch_write_mixed_and_partial_failure`)
- **오해**: 한 배치 안에서 같은 키의 Write 다음 Read 는 새 값을 본다.
  **실제**: 100 번 중 약 20 번 옛 값. 서브 트랜잭션은 병렬이다. (`test_same_key_twice_in_one_batch_is_not_ordered`)
- **오해**: 배치 결과의 `key` 는 내가 준 3-튜플 그대로다.
  **실제**: digest 가 붙은 4-튜플 `(ns, set, key, digest)`. (`test_batch_read_returns_per_record_results`)
- **오해**: `batch_write` 는 `[Write(...), Read(...)]` 리스트를 받는다.
  **실제**: `BatchRecords([...])` 로 감싸야 한다 (`ParamError`). (`test_batch_write_mixed_and_partial_failure`)

## 대응 테스트
- [tests/test_04_batch.py](../tests/test_04_batch.py)

## 참고
- 배치 연산 개요: https://aerospike.com/docs/database/learn/architecture/clients/batch/
- Python batch_read/batch_write/batch_operate: https://aerospike-python-client.readthedocs.io/en/latest/client.html#batch-operations
- BatchRecords 헬퍼: https://aerospike-python-client.readthedocs.io/en/latest/aerospike_helpers.batch.html
- 배치 정책: https://aerospike-python-client.readthedocs.io/en/latest/aerospike.html#batch-policies
- 배치 통계(batch_index_*, batch_sub_*): https://aerospike.com/docs/database/reference/metrics/
- 오류 코드(-16 BATCH_FAILED, -15 NO_RESPONSE, 27 FILTERED_OUT): https://aerospike.com/docs/database/reference/error-codes/
