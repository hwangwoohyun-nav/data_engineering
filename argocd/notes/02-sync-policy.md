# 02. Sync 정책: 자동 sync, prune, selfHeal, sync 옵션

**한 줄 요약**: `syncPolicy.automated` 는 "OutOfSync 가 되면 알아서 sync" 이지만 기본값은 **지우지도(prune) 않고 드리프트를 되돌리지도(selfHeal) 않으며**, 같은 커밋에 대해 한 번만 시도한다. 그래서 정책을 바꾼 뒤에는 다음 refresh 가 와야 반영된다.

## 핵심 개념
- **automated 의 세 플래그**: `prune`(Git 에서 사라진 리소스 삭제), `selfHeal`(라이브 변경을 되돌림), `allowEmpty`(리소스 0개로 가는 prune 허용). CLI 는 `--sync-policy automated`, `--auto-prune`, `--self-heal`, `--allow-empty`. 3.x 는 `automated.enabled: false` 로 설정은 남긴 채 끌 수 있다.
- **자동 sync 의 판단 규칙** (컨트롤러 `autoSync`, 테스트로 확인한 순서):
  1. OutOfSync 가 아니면 아무것도 안 한다.
  2. prune 이 꺼져 있고 "지우기만 하면 되는" 상태(모든 OutOfSync 리소스가 `requiresPruning`) 면 sync 시도 자체를 건너뛴다 → history 도 안 늘어난다.
  3. **같은 커밋 + 같은 source 로 이미 성공한 sync 가 있으면 다시 시도하지 않는다** (selfHeal 이 켜져 있을 때만 예외). 드리프트가 그대로 남는 이유.
  4. prune 이 켜져 있고 allowEmpty 가 꺼져 있는데 모든 리소스가 prune 대상이면 `SyncError` 조건("auto-sync will wipe out all resources") 을 붙이고 멈춘다.
  5. 자동 sync 의 retry 기본값은 `limit: 5` (수동 sync 는 retry 없음).
- **selfHeal 은 부분 sync**: OutOfSync 인 리소스만 `operation.sync.resources` 에 담아 sync 한다. 그래서 history 에 안 남는다 (01장 규칙). 라이브 변경은 watch 이벤트로 바로 감지되므로 refresh 없이도 몇 초 안에 돌아온다. 반복되면 지수 백오프(`controller.self.heal.backoff.*`: 2초 × 3ⁿ, 최대 300초).
- **refresh 가 언제 일어나는가**: 수동 refresh, `spec.source` 변경, 주기 만료(`timeout.reconciliation` 기본 180초 + 지터), destination/ignoreDifferences 변경, 리소스 watch 이벤트. **`syncPolicy` 변경은 사유가 아니다.** `--auto-prune` 을 켜도 `status.reconciledAt` 이 그대로이고, 다음 refresh 때 prune 된다.
- **sync 옵션** (`syncPolicy.syncOptions` 앱 전체 또는 리소스 애노테이션 `argocd.argoproj.io/sync-options`):
  | 옵션 | 효과 (확인한 것) |
  |---|---|
  | `CreateNamespace=true` | 목적지 네임스페이스가 없으면 만든다. 없으면 sync 가 `namespaces "..." not found` 로 Failed. 만든 네임스페이스는 관리 대상이 아니다 |
  | `Prune=false` (리소스 애노테이션) | 그 리소스는 Git 에서 빠져도 안 지운다. 대신 `requiresPruning` 인 채로 남아 앱은 계속 OutOfSync |
  | `ApplyOutOfSyncOnly=true` | sync 때 OutOfSync 인 리소스만 apply 한다 (`syncResult.resources` 에 그것만 남음). 기본은 전부 apply 하고 `unchanged` 로 기록 |
  | `Replace=true` | apply(3-way merge) 대신 replace. 라이브에만 있던 라벨이 사라진다 (apply 는 남긴다). 메시지 `... replaced` |
  | `ServerSideApply=true`, `PruneLast=true`, `Validate=false`, `PrunePropagationPolicy=` 등 | 문서 참고 (05장 훅, 13장에서 일부) |
- **retry**: `syncPolicy.retry.limit` + `backoff{duration,factor,maxDuration}`. 실패하면 `operationState.retryCount` 가 올라가다 limit 에서 멈추고 phase `Failed`. 검증 오류(이름 `Bad_Name`) 는 dry-run 단계에서 걸려 아무것도 적용되지 않는다.

## 헷갈렸던 점 / 함정
- Git 은 빈 디렉터리를 저장하지 않는다. 매니페스트를 전부 지우면 `path` 자체가 사라져 `ComparisonError`(app path does not exist) 가 되지 "wipe out" 안전장치가 아니다. README 같은 비-YAML 파일을 남겨 두면 "리소스 0개" 상태를 볼 수 있다.
- `app set --auto-prune` 직후 바로 prune 되길 기다리면 최대 3분(주기 refresh) 이 걸린다. 테스트는 `--refresh` 로 당긴다. 첫 실행에서 우연히 주기 refresh 가 와서 통과했고 두 번째는 180초 안에 안 와서 실패했다.
- ApplyOutOfSyncOnly 는 **operation 시점의 비교 결과** 를 쓴다. 리소스를 지우고 곧바로 수동 sync 하면 캐시엔 아직 Synced 라 아무것도 적용 안 되고 `syncResult.resources` 가 비는 일이 있다. refresh 로 OutOfSync 를 확인한 뒤 sync 해야 한다.
- 라이브에만 추가한 라벨은 diff 가 아니다(Synced 유지). Git 에 없는 필드는 "모르는 필드" 라 비교하지 않는다 (03장 diff).

## 오해 → 실제
- **오해**: `--auto-prune` 을 켜면 바로 (몇 초 안에) 자동 sync 가 돌아 prune 한다.
  **실제**: syncPolicy 변경은 refresh 사유가 아니라 `reconciledAt` 이 멈춰 있고, 다음 refresh 때 prune 된다. (`test_enabling_auto_prune_takes_effect_on_next_refresh`)
- **오해**: selfHeal 이 되돌린 sync 도 history 에 쌓인다 (같은 커밋 재sync).
  **실제**: selfHeal 은 OutOfSync 리소스만 고른 부분 sync 라 history 가 늘지 않는다. (`test_drift_stays_without_self_heal_then_heals`)
- **오해**: `ApplyOutOfSyncOnly` 를 켠 뒤 리소스를 지우고 바로 `app sync` 하면 그 리소스만 다시 만든다.
  **실제**: 비교 캐시가 갱신되기 전이면 아무것도 적용하지 않는다. refresh 로 OutOfSync 가 반영된 뒤 sync 해야 ConfigMap 하나만 `created` 로 남는다. (`test_apply_out_of_sync_only`)
- **오해**: 전체 sync 의 `syncResult.resources` 에는 바뀐 리소스만 들어간다.
  **실제**: 모든 리소스가 `unchanged`/`configured`/`created`/`pruned` 메시지와 함께 들어간다. 바뀐 것만 보려면 ApplyOutOfSyncOnly. (`test_enabling_auto_prune_takes_effect_on_next_refresh`)

## 대응 테스트
- [tests/test_02_sync_policy.py](../tests/test_02_sync_policy.py) — 자동 sync, Git 변경 반영, prune 기본 꺼짐/켜는 시점, Prune=false, selfHeal, allowEmpty, CreateNamespace, ApplyOutOfSyncOnly, Replace, retry, 선언적 YAML + enabled=false.
- 실습 파일: [manifests/02-sync-policy](../manifests/02-sync-policy) (`app/`, `broken/`, `application-automated.yaml`)

## 참고
- 자동 sync 정책: https://argo-cd.readthedocs.io/en/stable/user-guide/auto_sync/
- sync 옵션: https://argo-cd.readthedocs.io/en/stable/user-guide/sync-options/
- 컨트롤러 파라미터(self heal 백오프 등): https://argo-cd.readthedocs.io/en/stable/operator-manual/argocd-cmd-params-cm.yaml
- 자동 sync 판단 코드(3.6.7 `autoSync`): https://github.com/argoproj/argo-cd/blob/v3.6.7/controller/appcontroller.go
