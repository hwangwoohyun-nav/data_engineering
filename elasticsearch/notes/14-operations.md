# 14. 운영: 스냅샷/복원, _cat, 클러스터 설정

**한 줄 요약**: 백업은 **스냅샷 저장소(repository)** 에 찍는 스냅샷이고, 세그먼트가 불변이라 두 번째부터는 **새 파일만 복사하는 증분** 이다. 복원은 같은 이름의 열린 인덱스 위에는 안 되므로 지우거나 이름을 바꿔 복원한다. 상태 파악은 `_cat/*`, 동작 변경은 `cluster.put_settings`(transient > persistent > yml > 기본값) 와 인덱스 블록으로 한다.

## 핵심 개념

- **저장소**: `snapshot.create_repository(type="fs", settings={"location"})`. fs 는 `path.repo` 아래여야 하고 상대 경로면 그 기준으로 풀린다 (로컬 tar: `.es/snapshots`, docker: `/usr/share/elasticsearch/snapshots`). 운영은 S3/GCS/Azure 플러그인 저장소. `verify_repository` 로 모든 노드가 쓸 수 있는지 확인(다중 노드면 공유 스토리지여야).
- **스냅샷**: `snapshot.create(repository, snapshot, indices=, wait_for_completion=True)`. 기본 `include_global_state=true` 라 클러스터 상태 + **feature state(시스템 인덱스 `.tasks` 등)** 가 같이 들어간다. 인덱스만 백업하려면 `include_global_state=False`. 실행 중 쓰기는 막히지 않는다(그 시점의 커밋 기준). `snapshot.status` 의 `stats.incremental.file_count < total.file_count` 가 증분의 증거. 옛 스냅샷을 지워도 뒤 스냅샷이 참조하는 파일은 남아 완전하다.
- **복원**: `snapshot.restore(repository, snapshot, indices=, wait_for_completion=True)`. 같은 이름의 열린 인덱스가 있으면 `cannot restore index ... already exists in the cluster` → 인덱스를 지우거나 닫거나, `rename_pattern="(.+)"`, `rename_replacement="$1-restored"` 로 복사본으로 복원(특정 시점 데이터 꺼내 보기). SLM(snapshot lifecycle) 으로 주기 스냅샷을 자동화한다.
- **_cat API**: `format="json"` 을 주면 dict 목록(값은 **전부 문자열**), `h=` 로 열 선택, `s=` 정렬, `bytes="b"` 단위 고정. 안 주면 사람용 텍스트. `cat.indices/health/nodes/shards/thread_pool/segments/recovery`. `thread_pool` 의 `rejected` 가 늘면 bulk/search 과부하 신호.
- **클러스터 설정**: `cluster.put_settings(persistent=, transient=)`. 우선순위 transient > persistent > `elasticsearch.yml` > 기본값. `null` 로 제거. `get_settings(include_defaults=True, flat_settings=True)` 로 기본값(예: 디스크 워터마크 low 85% / high 90% / flood_stage 95%)까지 본다. transient 는 재시작에 날아가고 deprecated 흐름이라 persistent 를 쓴다.
- **인덱스 블록**: `indices.add_block(index, block="write"|"read"|"read_only"|"read_only_allow_delete"|"metadata")`. write 블록 상태에서 쓰기는 403 `cluster_block_exception: index write (api)`, 읽기는 된다. 해제는 `index.blocks.write: false`. 디스크가 flood_stage 를 넘으면 ES 가 `read_only_allow_delete` 를 스스로 걸고, 공간이 생기면 자동 해제한다.
- **통계**: `indices.stats(metric=)`(query_total, docs, store), `nodes.stats(metric="jvm,os")`(heap_used_percent), `cluster.stats`, `tasks.list(actions=, detailed=True)` 로 장기 작업(reindex, delete_by_query, forcemerge) 추적.

## 실습 순서

1. 상대 경로 fs 저장소 등록, verify, 100건 → s0(feature state 포함 확인) → s1(인덱스만) → +50건 → s2 증분 확인.
2. 같은 이름 위 복원 실패, rename 복원 100건, 삭제 후 s2 복원 150건, s1 삭제 뒤에도 s2 복원 OK.
3. `_cat` 들: json/텍스트, 문자열 값, thread_pool.
4. persistent + transient 동시 설정과 조회, include_defaults, null 제거.
5. write 블록 403 → 해제, 잘못된 블록 이름 400.
6. indices/nodes/cluster stats, tasks.list.

## 헷갈렸던 점 / 함정

- 스냅샷 삭제는 "참조되지 않는 파일만" 지우므로 큰 저장소에서 느리다. 저장소를 ES 밖에서 직접 건드리면 깨진다.
- 다중 노드의 fs 저장소는 모든 노드에 **같은 공유 경로** 가 마운트돼야 한다. 그래서 운영은 오브젝트 스토리지.
- `_cat` 의 json 값이 문자열이라 `docs.count` 를 비교하려면 int 변환.
- `cluster.routing.allocation.enable` 을 `primaries` 로 두고 롤링 재시작하는 것이 08장의 "노드 떠나면 복제본 재배치" 를 막는 표준 절차다. 끝나면 꼭 `null`.

## 오해 → 실제

- **오해**: `indices=idx` 로 스냅샷을 찍으면 그 인덱스만 들어간다.
  **실제**: 기본 `include_global_state=true` 라 feature state 로 `.tasks` 시스템 인덱스가 같이 들어갔다 (`indices` 에 둘, `feature_states` 에 `tasks`). 인덱스만 원하면 `include_global_state=False`. `test_snapshot_create_restore_and_incremental`.

## 스스로 답해볼 질문

- 스냅샷 두 번째는 전체를 다시 복사하나? → 아니다. 새 세그먼트 파일만 (`test_snapshot_create_restore_and_incremental`).
- 어제 상태를 지금 데이터 옆에 꺼내 보려면? → rename 복원.
- 설정이 어디서 왔는지 모르겠다면? → `get_settings(include_defaults=True)` 와 우선순위 (`test_cluster_settings_precedence`).

## 대응 테스트

- [tests/test_14_operations.py](../tests/test_14_operations.py)

## 참고

- 스냅샷/복원 개요: https://www.elastic.co/docs/deploy-manage/tools/snapshot-and-restore
- 공유 파일시스템 저장소 (path.repo): https://www.elastic.co/docs/deploy-manage/tools/snapshot-and-restore/shared-file-system-repository
- Create snapshot API (include_global_state, feature_states): https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-create
- Restore snapshot API (rename_pattern): https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-snapshot-restore
- cat APIs: https://www.elastic.co/docs/api/doc/elasticsearch/group/endpoint-cat
- 클러스터 설정 우선순위: https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-cluster-put-settings
- Index blocks: https://www.elastic.co/docs/reference/elasticsearch/index-settings/index-block
- 디스크 기반 샤드 할당 (워터마크): https://www.elastic.co/docs/reference/elasticsearch/configuration-reference/cluster-level-shard-allocation-routing-settings#disk-based-shard-allocation
