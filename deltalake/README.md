# Delta Lake (delta-rs)

Delta Lake 테이블 포맷을 Spark 없이 Python `deltalake`(delta-rs) 로 배운다. 포맷(parquet + `_delta_log`)은 Spark/Databricks 와 같다.

- 버전: deltalake 1.7.0, pyarrow 27.0.0 (`pyproject.toml`, uv.lock 으로 고정), Python 3.12
- 실행: `uv sync && uv run pytest` (모든 테스트는 임시 디렉터리에 테이블을 만든다. 외부 저장소 없음)

## 노트
| # | 노트 | 테스트 |
|---|------|--------|
| 01 | [Delta 테이블 = Parquet + 트랜잭션 로그](notes/01-table-and-log.md) | [test_01_table_and_log.py](tests/test_01_table_and_log.py) |
