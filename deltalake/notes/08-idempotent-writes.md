# 08. 조건부 overwrite 와 멱등 쓰기

**한 줄 요약**: 재실행이 안전한 쓰기는 두 가지다. (1) **범위를 통째로 교체**: `mode="overwrite", predicate="day = 'd1'"` (replaceWhere) 은 조건에 맞는 파일만 remove 하고 새 데이터를 add 하므로 몇 번 돌려도 같다. (2) **배치 번호 기록**: `CommitProperties(app_transactions=[Transaction(app_id, version)])` 로 로그에 `txn` 을 남기고, 쓰기 전에 `transaction_version(app_id)` 를 확인해 이미 반영된 배치를 건너뛴다. 평범한 append 는 멱등이 아니다.

## 핵심 개념
- **predicate overwrite**: `commitInfo.operationParameters.predicate` 에 조건이 남고, 조건 밖의 파일은 로그에 그대로다. 파티션 열이 아니어도 된다(`id = 3`) — 그 경우 조건이 걸린 파일만 재작성(06장 copy-on-write 와 같다).
- **데이터 검증**: 조건에 안 맞는 행이 섞여 있으면 "rows failed validation check: write predicate" 로 **커밋 전 거부**. "d1 을 교체한다면서 d2 를 끼워 넣는" 사고를 막는다.
- **txn 액션**: `{"txn": {"appId": "etl_job", "version": 2}}`. 테이블은 appId 별 최신 version 을 기억하고(`transaction_version()`), 체크포인트의 `txn` 열에도 남는다.
- **delta-rs 1.7 의 txn 은 기록만 한다.** 같은 version 을 또 커밋해도 막지 않는다 (Spark 의 `txnAppId/txnVersion` 옵션은 중복을 거부한다). 멱등성은 호출자가 `transaction_version()` 을 읽고 건너뛰는 코드로 만든다.
- **03장과의 결합**: 확인 → 쓰기 사이에 다른 writer 가 같은 배치를 넣으면? append 끼리는 충돌하지 않으므로 중복이 들어갈 수 있다. 완전한 보장은 "확인과 커밋이 한 트랜잭션" 이어야 하고 delta-rs 1.7 에는 없다. 같은 app_id 의 writer 를 하나로 두는 것이 현실적 답.
- **선택 기준**: 배치 = 파티션(날짜) 단위면 predicate overwrite 가 가장 단순하고 강하다. 행 단위 증분이면 txn + MERGE(06장, 키 기준 upsert 는 그 자체로 멱등).

## 실습 순서
```bash
cd deltalake
uv run pytest tests/test_08_idempotent_writes.py -v
uv run python -c "
import pyarrow as pa; from deltalake import DeltaTable, write_deltalake
t = pa.table({'day':['d1','d2'],'v':[1,2]}); write_deltalake('/tmp/rw', t, partition_by=['day'])
for _ in range(3): write_deltalake('/tmp/rw', pa.table({'day':['d1'],'v':[9]}), mode='overwrite', predicate=\"day = 'd1'\")
print(DeltaTable('/tmp/rw').to_pyarrow_table(engine='datafusion').to_pydict(), DeltaTable('/tmp/rw').version())"
```

## 헷갈렸던 점 / 함정
- **(2026-12-24) `app_transactions` 가 중복 커밋을 거부할 줄 알았다.** 같은 version 2 를 두 번 써도 둘 다 들어갔다. 1.7 에서는 "기록" 이지 "잠금" 이 아니다. 거부를 기대하고 재시도 루프를 짜면 중복이 쌓인다.
- predicate overwrite 는 조건에 맞는 **파일** 을 지우고 새 데이터를 넣는다. 조건이 비파티션 열이면 그 파일의 조건 밖 행은 복사되어 보존된다(테스트: `id = 3` 교체 뒤 `id = 4` 는 그대로). 즉 "조건에 맞는 행 삭제 + 새 데이터 삽입" 과 같다.
- 새 데이터가 **빈 테이블** 이어도 predicate overwrite 는 된다 = 조건부 삭제. 단 스키마는 맞춰야 한다.
- `Transaction` 은 `deltalake` 최상위에서 import 한다. `CommitProperties(app_transactions=[...])` 는 리스트.
- `transaction_version()` 은 모르는 app_id 에 `None`. `or 0` 로 받으면 첫 배치 번호를 1 부터 시작해야 한다.

## 오해 → 실제 (테스트로 확인)
- **오해**: `app_transactions` 로 같은 배치가 두 번 들어가는 것을 Delta 가 막아 준다.
  **실제**: 기록만 하고 막지 않는다. 호출자가 `transaction_version()` 을 보고 건너뛴다. (`test_app_transaction_records_the_batch_version_but_does_not_enforce_it`, `test_idempotent_append_is_the_caller_checking_transaction_version`)
- **오해**: overwrite 에 predicate 를 주면 데이터 쪽도 알아서 걸러 준다.
  **실제**: 조건 밖 행이 있으면 커밋이 거부된다. 거르는 게 아니라 검증. (`test_data_outside_the_predicate_is_rejected`)
- **오해**: predicate overwrite 는 파티션 열에만 된다.
  **실제**: `id = 3` 같은 일반 열도 된다. 해당 파일만 재작성. (`test_predicate_can_be_a_non_partition_column`)
- **오해**: append 를 두 번 해도 Delta 가 중복을 알아챈다.
  **실제**: 2행이 된다. (`test_plain_append_is_not_idempotent`)

## 스스로 답해볼 질문
1. 어제 파티션을 predicate overwrite 로 재적재하는 동안 다른 job 이 오늘 파티션에 append 하면 충돌하나? (03장 표로 답하기)
2. 소스에서 같은 배치가 "일부만" 다시 오면(재전송 중 절반) txn 방식과 MERGE 방식 각각 결과는?
3. Airflow 의 재시도(03장 retries)와 Delta 의 멱등 쓰기를 어떻게 짝지어야 하나? 배치 번호를 무엇으로 정하나? (logical_date, run_id)

## 대응 테스트
- [tests/test_08_idempotent_writes.py](../tests/test_08_idempotent_writes.py)

## 참고
- delta-rs 쓰기: predicate(replaceWhere) — https://delta-io.github.io/delta-rs/usage/writing/#overwriting-a-partition
- CommitProperties / Transaction API: https://delta-io.github.io/delta-rs/api/delta_writer/
- Delta 프로토콜: Transaction Identifiers (txn) — https://github.com/delta-io/delta/blob/master/PROTOCOL.md#transaction-identifiers
- Spark 의 idempotent writes (txnAppId/txnVersion, 비교용): https://docs.delta.io/latest/delta-batch.html#idempotent-writes
