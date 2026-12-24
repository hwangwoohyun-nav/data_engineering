# 07. Deletion Vector

**한 줄 요약**: Deletion Vector(DV)는 "이 parquet 의 몇 번째 행은 지워졌다" 를 담은 작은 비트맵이다. DELETE 가 파일을 다시 쓰는 대신 DV 만 쓰고 같은 parquet 을 `remove` + `add(deletionVector=…)` 로 다시 커밋한다. 06장의 "1행 삭제 = 600KB 재작성" 이 "45바이트 쓰기" 가 된다. 단, **delta-rs 1.7 은 DV 를 읽기만 하고 쓰지는 않는다.**

## 핵심 개념
- **동작 (Spark 가 만든 fixture 로 확인)**: 10행 parquet 에서 2행 DELETE → parquet 은 그대로 10행, `deletion_vector_<uuid>.bin` 45바이트 생성, 로그에는 같은 경로의 `remove` 와 `add{deletionVector: {storageType: "u", pathOrInlineDv, offset, sizeInBytes: 36, cardinality: 2}}`. `operationMetrics.numCopiedRows = 0`.
- **storageType**: `u` = 상대 경로(UUID 를 base85 로 인코딩한 것이 pathOrInlineDv), `i` = 로그 안에 인라인, `p` = 절대 경로. 비트맵은 RoaringBitmap.
- **읽기**: 리더가 parquet 을 읽고 DV 로 행을 거른다. `dt.deletion_vectors()` 가 파일별 `selection_vector`(행별 살아 있나)를 보여 준다. `dt.count()` 는 DV 를 반영한 8.
- **프로토콜**: `reader_features=["deletionVectors"]`, `minReaderVersion 3 / minWriterVersion 7`. DV 를 이해 못 하는 리더는 **읽기 자체가 거부** 된다 (지워진 행을 돌려주면 틀린 답이므로). delta-rs 의 pyarrow 엔진/`to_pyarrow_dataset()` 이 그 경우다.
- **쓰기 (delta-rs 1.7)**: `delta.enableDeletionVectors=true` 로 만들어도 `delete()` 는 copy-on-write(`num_copied_rows 99999`) 다. `.bin` 도 안 생긴다. 즉 **프로토콜만 올라가고 이득은 없다.** DV 를 실제로 쓰는 것은 Spark(delta-spark 2.3+)/Databricks.
- **트레이드오프**: 쓰기는 싸지고 읽기는 비싸진다(parquet + DV 병합). DV 가 쌓이면 OPTIMIZE 가 DV 를 적용해 파일을 다시 쓴다(purge). 읽기 위주 테이블은 끄는 것이 낫다.

## 실습 순서
```bash
cd deltalake
uv run pytest tests/test_07_deletion_vectors.py -v
cat tests/fixtures/table-with-dv-small/_delta_log/00000000000000000001.json | python3 -m json.tool --json-lines | grep -A6 deletionVector
uv run python -c "
import pyarrow as pa; from deltalake import DeltaTable
dt = DeltaTable('tests/fixtures/table-with-dv-small'); print(dt.count(), pa.table(dt.deletion_vectors().read_all()).to_pylist())"
```

## 헷갈렸던 점 / 함정
- **(2026-12-24) delta-rs 1.7 은 DV 를 쓰지 않는다.** 목차의 "DV 가 켜지면 06 의 답이 어떻게 바뀌나" 는 delta-rs 에서는 "안 바뀐다" 다. 속성만 켜면 pyarrow 리더가 전부 막히고 삭제 비용은 그대로인 최악의 조합. 이 레포의 쓰기 측 증거는 Spark 가 만든 fixture(`tests/fixtures/table-with-dv-small`, delta-rs 테스트 데이터)에서 가져왔다.
- `alter.add_feature(TableFeatures.DeletionVectors)` 는 `allow_protocol_versions_increase=True` 가 없으면 거부된다. 올리면 되돌릴 수 없다 (프로토콜 다운그레이드는 없다).
- `to_pyarrow_dataset()` 은 이름과 달리 pyarrow 경로라 DV 테이블을 못 읽는다. datafusion 엔진의 `to_pyarrow_table()` / `count()` 를 쓴다.
- DV 가 있는 parquet 을 Delta 를 모르는 도구(`pq.read_table`)로 직접 읽으면 지워진 행이 돌아온다. 데이터 레이크에서 "parquet 직접 읽기" 가 위험한 이유.
- `deletion_vectors()` 는 `RecordBatchReader` 를 돌려준다. `pa.table(reader.read_all())` 로 본다.

## 오해 → 실제 (테스트로 확인)
- **오해**: `delta.enableDeletionVectors=true` 면 delta-rs 의 delete 도 DV 를 쓴다.
  **실제**: 파일 재작성 그대로(`copied_rows 99999`), `.bin` 없음. 프로토콜만 올라간다. (`test_delta_rs_1_7_does_not_write_deletion_vectors_even_when_enabled`)
- **오해**: DV 테이블은 지원 안 하는 리더에서 "지워진 행이 보이는" 정도로 끝난다.
  **실제**: `DeltaProtocolError` 로 읽기 자체가 거부된다. DV 가 하나도 없어도 feature 가 켜져 있으면 같다. (`test_pyarrow_engine_refuses_dv_tables_datafusion_reads_them`, `test_enabling_the_feature_locks_out_pyarrow_readers_for_nothing`)
- **오해**: DV 삭제도 로그에는 새 parquet 경로가 add 된다.
  **실제**: `remove` 와 `add` 의 path 가 **같다**. 바뀐 것은 `deletionVector` 필드뿐. (`test_the_log_records_the_dv_on_the_same_file_path`)

## 스스로 답해볼 질문
1. DV 가 100개 쌓인 파일을 읽는 비용은? 언제 "DV 적용 후 재작성(purge)" 이 이득인가?
2. 같은 파일에 DELETE 가 두 번 오면 DV 는 두 개가 되나, 하나로 합쳐지나? (add 의 deletionVector 는 하나)
3. delta-rs 가 DV 를 못 쓰는 환경에서 Spark 가 DV 로 지운 테이블에 delta-rs 가 append 하면 문제가 있나? (writer feature 요구 vs append 가 건드리는 것)

## 대응 테스트
- [tests/test_07_deletion_vectors.py](../tests/test_07_deletion_vectors.py) · fixture: [tests/fixtures/table-with-dv-small/](../tests/fixtures/table-with-dv-small/) (delta-rs `crates/test/tests/data/table-with-dv-small` 복사)

## 참고
- Delta 프로토콜: Deletion Vectors — https://github.com/delta-io/delta/blob/master/PROTOCOL.md#deletion-vectors
- Deletion Vector 설명 (Delta 문서): https://docs.delta.io/latest/delta-deletion-vectors.html
- delta-rs 프로토콜 지원 현황 (features): https://delta-io.github.io/delta-rs/delta-lake-protocol/ (README 의 "Protocol support" 표)
- delta-rs DeltaTable.deletion_vectors API: https://delta-io.github.io/delta-rs/api/delta_table/
