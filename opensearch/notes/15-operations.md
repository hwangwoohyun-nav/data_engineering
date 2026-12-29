# 15. 운영: 스냅샷/복원, _cat, 클러스터 설정, alerting

**한 줄 요약**: 백업은 `path.repo` 아래 fs(또는 S3) 저장소에 **증분 스냅샷**으로 찍고, 복원은 같은 이름의 열린 인덱스엔 안 되므로 rename 하거나 close 한다. 상태는 `_cat/*`(문자열 값, `format=json`) 과 `_nodes/stats`, `_tasks` 로 보고, 동적 설정은 transient(재시작에 사라짐) > persistent > yml > 기본값 순으로 먹으며 명시한 키는 `defaults` 에서 빠진다. 알림은 alerting 플러그인의 monitor(입력 검색 → painless 트리거 → notifications 채널 액션) 로 하고 `_execute` 로 즉시 돌려 본다.

## 핵심 개념

- **스냅샷 저장소**: `opensearch.yml` 의 `path.repo` 에 있는 경로만 fs 저장소로 등록된다(아니면 `repository_exception`). compose 는 named volume 을 `/usr/share/opensearch/snapshots` 에 붙이는데, 이미지에 그 디렉터리가 없으면 volume 이 root 소유로 만들어져 `cannot create blob store` 가 나므로 Dockerfile 에서 `mkdir` 해 둔다. `verify_repository` 로 각 노드가 쓸 수 있는지 확인.
- **스냅샷**: `snapshot.create(..., wait_for_completion=True)` → `state: SUCCESS`, 샤드 수. 세그먼트 파일 단위 증분이라 두 번째 스냅샷의 `stats.incremental.file_count` < `total.file_count`. 스냅샷 하나를 지워도 다른 스냅샷이 공유하는 파일은 남는다. `include_global_state: false` 로 템플릿/설정은 빼고 인덱스만.
- **복원**: 같은 이름의 **열린** 인덱스가 있으면 `snapshot_restore_exception`. 방법은 두 가지: `rename_pattern/rename_replacement` 로 새 이름에 복원하거나, 인덱스를 `close` 한 뒤 제자리 복원(현재 내용이 스냅샷 시점으로 돌아간다). 복원된 인덱스는 스냅샷과 독립이다.
- **_cat**: `indices/shards/nodes/thread_pool/allocation/plugins/health/segments/snapshots`. 기본은 텍스트 표, `format=json` 이면 리스트이되 **값은 전부 문자열**(`"pri": "2"`). `h=` 로 열 선택, `s=` 로 정렬. 노드 역할 `dimr`(data/ingest/cluster_manager/remote_cluster_client), 열 이름은 `cluster_manager`(master 아님). 번들 플러그인 27 개(security, knn, sql, index-management, alerting, ml, neural-search, notifications, …).
- **클러스터 설정**: `cluster.put_settings({"transient"|"persistent": {...}})`, `None` 으로 되돌림. `get_settings(include_defaults=True)` 의 `defaults` 는 **명시하지 않은 키만** 담는다(명시하면 그 키는 transient/persistent 쪽으로 옮겨 간다). 모르는 키는 `settings_exception: ... not recognized`, 정적 설정(`node.name`) 은 400. 디스크 워터마크 기본 low 85% / high 90% / flood_stage 95%(단일 데이터 노드엔 `enable_for_single_data_node: false` 라 적용 안 됨). `cluster.routing.allocation.enable: primaries` 는 롤링 재시작 때 replica 이동을 막는 데 쓴다.
- **관찰**: `nodes.stats(metric="jvm,fs,indices")`, `nodes.hot_threads()`(텍스트), `tasks.list(actions=...)`(자기 자신 `cluster:monitor/tasks/lists` 도 보인다), `cluster.pending_tasks()`, `cluster.health(level="indices")`. 보안 플러그인/ISM/ML 의 시스템 인덱스(`.opendistro_security`, `.opendistro-ism-config`, `.plugins-ml-*`) 가 같이 보인다.
- **alerting**: notifications 플러그인에 채널(`config_type: webhook|slack|email|sns|…`) 을 만들고, monitor(`query_level_monitor`: `inputs[].search` 검색, `triggers[].condition.script`(painless, `ctx.results[0].hits.total.value > 1`), `actions[]`(`destination_id` = 채널, mustache `message_template`)) 를 등록한다. `enabled: false` 면 스케줄은 안 돌고 `_execute?dryrun=false` 로 즉시 실행(dryrun=true 는 액션을 안 보낸다). 조건이 참이면 alert 가 `ACTIVE`, 다음 실행에서 거짓이 되면 `COMPLETED`. webhook 은 컨테이너에서 호스트로 가므로 수신기는 docker 네트워크 게이트웨이(`docker network inspect opensearch_default`) 에 바인딩한다. 그 밖에 bucket-level(집계 버킷별)·document-level monitor, throttle, 그리고 Dashboards 의 Alerting UI.

## 헷갈렸던 점 / 함정

- `rename_pattern` 은 정규식 전체 매치(`(.+)`), replacement 는 `$1`.
- `_cat` 의 `rejected` 같은 숫자도 문자열이라 비교할 땐 `int()` 또는 문자열 비교.
- alerting monitor 삭제 응답엔 `result` 키가 없다(`_id`/`_version` 만). notifications 채널 삭제는 `delete_response_list`.

## 오해 → 실제

- **오해**: 설정을 transient 로 바꿔도 `defaults` 엔 원래 기본값이 계속 보일 것이다.
  **실제**: 명시한 키는 `defaults` 에서 빠진다(기본값을 보려면 되돌린 뒤). `test_cluster_settings_and_stats`.
- **오해**: 모르는 설정 키는 `illegal_argument_exception` 일 것이다.
  **실제**: `settings_exception: transient setting [cluster.nope], not recognized`. `test_cluster_settings_and_stats`.
- **오해**: compose 의 named volume 을 `path.repo` 에 붙이기만 하면 fs 저장소가 될 것이다.
  **실제**: 이미지에 디렉터리가 없으면 root 소유 volume 이 만들어져 `cannot create blob store`. Dockerfile 에서 디렉터리를 만들어 둔다 (`docker exec -u root chown` 으로 기존 volume 복구).

## 스스로 답해볼 질문

- 실수로 지운 문서를 스냅샷에서 되살리려면? → 같은 이름으로 열린 인덱스엔 복원 불가. rename 복원 뒤 reindex 하거나 close 뒤 제자리 복원 (`test_snapshot_and_restore`).
- 알림이 안 올 때 어디를 보나? → `_execute` 의 `trigger_results[].action_results[].error`, 채널 설정, 컨테이너 → 호스트 네트워크 (`test_alerting_monitor_and_notification`).

## 대응 테스트

- [tests/test_15_operations.py](../tests/test_15_operations.py)

## 참고

- 스냅샷/복원: https://docs.opensearch.org/latest/tuning-your-cluster/availability-and-recovery/snapshots/snapshot-restore/
- _cat API: https://docs.opensearch.org/latest/api-reference/cat/index/
- 클러스터 설정 API: https://docs.opensearch.org/latest/api-reference/cluster-api/cluster-settings/ , 설정 종류: https://docs.opensearch.org/latest/install-and-configure/configuring-opensearch/index/
- nodes stats / tasks: https://docs.opensearch.org/latest/api-reference/nodes-apis/nodes-stats/ , https://docs.opensearch.org/latest/api-reference/tasks/
- alerting: https://docs.opensearch.org/latest/observing-your-data/alerting/index/ , API: https://docs.opensearch.org/latest/observing-your-data/alerting/api/
- notifications: https://docs.opensearch.org/latest/observing-your-data/notifications/index/ , API: https://docs.opensearch.org/latest/observing-your-data/notifications/api/
