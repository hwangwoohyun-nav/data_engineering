# 10. 테이블 서비스: cleaning, compaction, clustering, archival

**한 줄 요약**: Hudi 는 쓰기마다 옛 파일 슬라이스(COW)·로그(MOR)·requested/inflight 메타 파일을 남기므로, 그것들을 치우는 서비스가 따로 있다. cleaner 가 옛 슬라이스를 지우고(타임 트래블 한계를 정한다), compaction 이 MOR 로그를 base 에 합치고, clustering 이 작은 파일을 합치거나 정렬하며, archival 이 옛 instant 를 활성 타임라인에서 `history/` 로 옮긴다. 모두 기본은 inline(쓰기 끝에 같은 잡에서) 이고, 프로시저로 수동 실행할 수도 있다.

## 핵심 개념
- **cleaning**: 정책 `hoodie.clean.policy=KEEP_LATEST_COMMITS`(기본, `hoodie.clean.commits.retained=10`) 또는 `KEEP_LATEST_FILE_VERSIONS`(`fileversions.retained`). `hoodie.clean.automatic=false` 로 끄면 쌓이기만 한다. 수동: `CALL run_clean(table => ..., retain_commits => n)`, 이력: `CALL show_cleans`. clean 메타데이터(`*.clean`) 도 Avro. **타임 트래블 한계**: clean 메타데이터의 earliestCommitToRetain 보다 앞선 instant 는 파일이 남아 있어도 `Cleaner cleaned up the timestamp of interest` 로 거부된다.
- **compaction (MOR)**: inline 기본 on, `hoodie.compact.inline.max.delta.commits=5`. `hoodie.compact.inline=false` 면 로그만 쌓인다. 수동은 두 단계: `CALL run_compaction(op => 'schedule', table => ...)` 가 `<instant>.compaction.requested` 계획만 남기고(`show_compaction` 의 state REQUESTED), `op => 'execute'` 가 실행한다. 계획 instant 가 "경계" 라 그 뒤에 쓴 로그는 base 에 안 들어가고 다음 compaction 몫이다. 완료 액션은 `commit` 이고 타임라인에서는 계획 시점(뒤에 쓴 deltacommit 보다 앞) 에 놓인다.
- **clustering**: `hoodie.clustering.inline=true` + `inline.max.commits` 마다, `plan.strategy.small.file.limit` 미만 파일들을 `target.file.max.bytes` 크기로 합친다(`replacecommit`). `plan.strategy.sort.columns` 를 주면 합치면서 정렬한다. 옛 파일은 clean 전까지 남고, 읽기는 합쳐진 파일만 본다. `CALL show_clustering` 의 `input_group_size` 는 파일 수가 아니라 그룹 수.
- **archival**: 활성 타임라인이 `hoodie.keep.max.commits` 를 넘으면 `keep.min.commits` 만 남기고 `.hoodie/timeline/history/` 로 옮긴다. 1.x 는 LSM 트리(parquet + `manifest_N` + `_version_`). 아카이브된 커밋보다 앞에서 시작하는 증분 쿼리는 그냥 된다(현재 상태). `as.of.instant` 는 형식(`yyyyMMddHHmmss[SSS]`, `yyyy-MM-dd ...`) 을 검사해 `0` 은 거부한다.
- **requested/inflight 파일은 지워지지 않는다**: 완료된 커밋의 `.requested`/`.inflight` 도 타임라인 디렉터리에 남는다. "pending" 을 세려면 완료 파일이 없는 instant 만 골라야 한다.

## 헷갈렸던 점 / 함정
- bulk_insert 는 입력 파티션마다 파일을 만든다(05장). 작은 파일 수를 세는 테스트는 그걸 감안해야 한다(3회 쓰기 → 6개).
- `retain_commits=1` 은 "최신 커밋 하나만 타임 트래블 가능" 이지 "슬라이스 하나만 남김" 이 아니다. 디스크에는 2개가 남는다.
- compaction 을 schedule 만 해 두고 잊으면 로그가 base 에 영영 안 합쳐진 채 execute 를 기다린다. `show_compaction` 으로 REQUESTED 가 남아 있는지 본다.

## 오해 → 실제
- **오해**: clean 된 instant 로 타임 트래블하면 파일 없음 오류가 나고, 파일이 남은 instant(c2) 는 된다.
  **실제**: 둘 다 `Cleaner cleaned up the timestamp of interest` 로 거부된다. 파일 존재가 아니라 clean 메타데이터 기준이다. (`test_cleaner_keeps_latest_commits_and_breaks_older_time_travel`)
- **오해**: 아카이브된 커밋은 `CALL show_archived_commits` 로 본다.
  **실제**: 0건. `show_timeline(show_archived => true)` 도 ACTIVE 만 보여준다. 1.x LSM 아카이브(`history/*.parquet`) 를 프로시저가 아직 못 읽는다. (`test_archival_moves_old_instants_to_history`)
- **오해**: compaction 완료 커밋은 타임라인 맨 끝에 온다.
  **실제**: 계획 instant 로 기록되어, 계획 뒤에 쓴 deltacommit 보다 앞에 놓인다. (`test_manual_compaction_schedule_then_execute`)

## 스스로 답해볼 질문
- clean 이 지운 파일을 다른 리더가 아직 읽고 있으면? (운영에서 retained 를 리더의 최대 실행 시간보다 길게 잡는 이유)
- async compaction/clustering 을 별도 잡으로 돌리면 writer 와 어떻게 조율하나? (11장 lock provider)

## 대응 테스트
- [tests/test_10_table_services.py](../tests/test_10_table_services.py)

## 참고
- 공식 문서: https://hudi.apache.org/docs/cleaning/ , https://hudi.apache.org/docs/compaction/ , https://hudi.apache.org/docs/clustering/ , https://hudi.apache.org/docs/timeline/#lsm-timeline-history (archival), https://hudi.apache.org/docs/procedures/
