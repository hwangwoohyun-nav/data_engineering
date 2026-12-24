# 03. COW vs MOR

**한 줄 요약**: Copy-on-Write 는 갱신 때마다 파일 그룹의 parquet 전체를 새 슬라이스로 다시 쓰고, Merge-on-Read 는 갱신을 숨김 `.log` 파일에 붙였다가(deltacommit) compaction 때 parquet 으로 합친다. 읽기는 snapshot(병합) 과 read_optimized(base parquet 만) 로 나뉜다. 단, MOR 도 "작은 파일 그룹에 신규 키가 배정되면" base 를 다시 쓴다.

## 핵심 개념
- **COW**: 쓰기 액션 `commit`. 파일 그룹마다 parquet 슬라이스가 쌓인다. 읽기는 항상 최신 슬라이스 하나.
- **MOR**: 쓰기 액션 `deltacommit`. 갱신/삭제는 `.<fileId>_<deltacommit instant>.log.<n>_<writeToken>` 숨김 파일에 블록으로 붙는다. 삭제도 로그 블록이다.
- **쿼리 타입 (`hoodie.datasource.query.type`)**: `snapshot`(기본, base + log 병합), `read_optimized`(base parquet 만 → compaction 전 갱신은 안 보임, COW 처럼 빠름), `incremental`(09장).
- **compaction**: 로그를 base 에 합쳐 새 parquet 슬라이스를 만든다. inline 기본 on, `hoodie.compact.inline.max.delta.commits`(기본 5) 개의 deltacommit 마다. 타임라인에는 `compaction` 요청/진행 뒤 완료 액션이 `commit` 으로 남는다. 옛 parquet/log 는 남는다(clean 몫, 10장).
- **쓰기 비용**: 1,000행 테이블에 1행 갱신 5번 → COW 증가분이 MOR(로그만) 의 5배 이상. 테스트는 `hoodie.compact.inline=false` 로 compaction 을 끄고 쟀다.
- **MOR 의 insert 경로**: Bloom 인덱스는 로그 파일을 인덱싱하지 못하므로 신규 키는 parquet 으로 간다. 작은 파일 그룹이 있으면 그 그룹의 base 를 새 슬라이스로 다시 쓰면서 같은 배치의 갱신도 거기에 합친다. `hoodie.parquet.small.file.limit=0` 으로 끄면 신규 키는 새 파일 그룹, 갱신은 로그로 분리된다.

## 헷갈렸던 점 / 함정
- 로그 파일은 점으로 시작하는 숨김 파일이다. `ls` 나 glob 에 안 잡혀서 "로그가 안 생겼다" 고 착각했다.
- `read_optimized` 는 MOR 의 base 만 읽는 옵션이라 COW 에서는 snapshot 과 같다.
- 작은 테스트 테이블은 모든 파일 그룹이 "작은 파일" 이라 MOR 이 자꾸 base 를 다시 쓴다. 로그 동작을 보려면 갱신만 있는 배치를 쓰거나 small file limit 을 0 으로 둔다.

## 오해 → 실제
- **오해**: 로그 파일 이름에는 붙어 있는 base 파일의 instant 가 들어간다.
  **실제**: 로그를 쓴 deltacommit 의 instant 가 들어간다 (1.x 이름 규칙). (`test_mor_upsert_appends_log_instead_of_rewriting_parquet`)
- **오해**: MOR 은 두 번째 쓰기부터 무조건 로그만 쓴다.
  **실제**: 갱신만 있는 배치는 로그. 신규 키가 작은 파일 그룹에 배정되면 base parquet 을 다시 쓰고 갱신도 함께 들어가서 read_optimized 에도 새 값이 보인다. (`test_mor_inserts_into_small_file_group_rewrite_base_file`)

## 스스로 답해볼 질문
- 로그 파일을 인덱싱할 수 있는 인덱스(RECORD_INDEX 등) 를 쓰면 신규 키도 로그로 갈까? (04장)
- compaction 을 async 로 돌리면 읽기 쪽은 무엇을 보나? (10장)

## 대응 테스트
- [tests/test_03_cow_vs_mor.py](../tests/test_03_cow_vs_mor.py)

## 참고
- 공식 문서: https://hudi.apache.org/docs/table_types/ , https://hudi.apache.org/docs/compaction/ , https://hudi.apache.org/docs/file_layouts/ , https://hudi.apache.org/docs/configurations/#Compaction-Configs
