# 05. Asset Bundles: databricks.yml, 타깃(dev/prod) 해석, 변수 우선순위, deploy 가 하는 일

**한 줄 요약**: Asset Bundle 은 "코드 + 리소스 정의(YAML) + 타깃" 을 한 디렉터리로 묶어 `databricks bundle validate/deploy` 로 워크스페이스에 올리는 IaC 다. `mode: development` 타깃은 리소스 이름에 `[dev <user>]` 접두어, 스케줄 정지, 사용자 홈 아래 경로를 자동 적용하고, `deploy` 는 파일 업로드 → Jobs API 로 생성/갱신 → 상태 파일을 워크스페이스에 저장한다. 전부 mock 워크스페이스로 재현했다.

## 핵심 개념
- **구조**: `bundle.name`, `variables`(설명/기본값), `resources.jobs.<key>`(Jobs API 의 settings 와 같은 필드), `targets.<name>`(`mode`, `default`, `variables`, `workspace.root_path` 등). `${bundle.target}`, `${var.catalog}`, `${bundle.name}` 치환. 로컬 상대 경로(`./src/job.py`) 는 워크스페이스 경로(`<root_path>/files/src/job.py`) 로 바뀐다.
- **dev 모드가 바꾸는 것** (`validate -o json` 으로 확인): 잡 이름 `[dev me] nightly_dev`, `tags: {dev: me}`, `schedule.pause_status: PAUSED`, `max_concurrent_runs: 4`, `queue.enabled`, `root_path: /Workspace/Users/<user>/.bundle/<name>/dev`. prod 모드는 이름 그대로, `UNPAUSED`, 태그 없음. `/Workspace/Shared` 아래 root_path 는 "모든 사용자가 쓸 수 있다" 경고.
- **변수 우선순위**: `--var catalog=x` > 환경변수 `BUNDLE_VAR_catalog` > 타깃의 `variables` > `variables.<name>.default`.
- **validate 도 네트워크를 쓴다**: `/api/2.0/preview/scim/v2/Me`(현재 사용자 → 경로/접두어), `workspace/get-status` + **`workspace/mkdirs`**(루트 디렉터리를 만든다!), 텔레메트리 `POST /telemetry-ext`. 자격 증명 없이는 validate 가 안 된다.
- **deploy 순서**: 원격 상태 조회(`workspace/export?direct_download=true` 로 `state/resources.json`) → `workspace-files/import-file/<path>` 로 소스 파일 업로드 → `jobs/create`(이미 있으면 `jobs/get` + `jobs/reset`) → `state/{resources,metadata,deployment}.json` 업로드. 출력: `Files: 2 uploaded`, `Resources: 1 created, 0 changed, …`. 두 번째 deploy 는 `0 created, 1 changed`. CLI 1.33 은 terraform 없이 "direct" 엔진으로 배포한다.
- **생성된 잡의 흔적**: `deployment: {kind: BUNDLE, metadata_file_path: …/state/metadata.json}`, `edit_mode: UI_LOCKED`(UI 에서 수정 금지), `format: MULTI_TASK`. `bundle summary` 는 잡 URL(`<host>/jobs/<id>?w=<workspace_id>`) 을 보여 준다 — workspace id 는 응답 헤더 `X-Databricks-Org-Id` 에서 온다.
- **도구**: `bundle schema`(1.4MB JSON Schema, 편집기 자동완성), `bundle init`(템플릿 `default-python`, `default-sql`, `default-minimal`, `default-scala`, `pydabs`), `bundle validate`(경고: `unknown field`), `bundle destroy`.

## 헷갈렸던 점 / 함정
- CLI 가 `/.well-known/databricks-config` 의 `workspace_id` 와 응답 헤더의 org id 를 비교한다. 다르면 `summary` 가 `workspace_id … does not match the connected workspace` 로 실패한다(mock 에선 둘을 맞춘다).
- mock 의 `workspace/export` 는 `direct_download=true` 면 raw 바이트를 줘야 한다. JSON 으로 주면 CLI 가 상태를 "serial=0 lineage=''" 로 읽어 `lineage mismatch` 로 재배포가 막힌다.
- `bundle destroy` 는 mock 에서 `No active deployment found` 로 끝나 검증하지 못했다(원격 상태 탐색 경로가 더 있는 듯). 테스트에서 뺐다.
- 이 세션의 CLI 는 stderr 에 `claude-code-hint`/`databricks aitools install` 안내를 찍는다. 테스트는 stderr 를 검사할 때 특정 문구만 본다.

## 오해 → 실제
- **오해**: 모르는 필드가 있으면 validate 가 실패한다.
  **실제**: `Warning: unknown field: bogus_field` 경고일 뿐 rc 0. 오타는 조용히 무시된다. (`test_unknown_fields_are_warnings_not_errors`)
- **오해**: validate 는 로컬에서 YAML 만 검사한다.
  **실제**: 사용자 조회에 더해 루트 디렉터리까지 만든다. (`test_development_mode_rewrites_names_paths_and_schedules`)
- **오해**: 상태 파일은 소스와 함께 먼저 올라간다.
  **실제**: 소스 업로드 → 잡 생성 → 상태 업로드. 상태엔 생성된 job_id 가 들어가야 하므로. (`test_deploy_uploads_files_and_state_then_creates_the_job_and_redeploy_resets_it`)

## 스스로 답해볼 질문
1. dev 모드의 `[dev me]` 접두어가 있으면 같은 번들을 두 사람이 같은 워크스페이스에 배포해도 충돌하지 않는다. prod 는 어떻게 한 사람만 배포하게 막나? (`deployment.lock`, CI 의 서비스 주체 `run_as`)
2. 상태 파일을 워크스페이스에 두는 이유는? 로컬 `.databricks/` 가 사라지면 어떻게 되나?
3. `edit_mode: UI_LOCKED` 잡을 UI 에서 급히 고쳐야 한다면? (`bundle deploy` 로만 바꾸거나 `bundle deployment bind/unbind`)

## 대응 테스트
- [tests/test_05_bundles.py](../tests/test_05_bundles.py)

## 참고
- Asset Bundles 개요: https://docs.databricks.com/aws/en/dev-tools/bundles/
- databricks.yml 설정 레퍼런스: https://docs.databricks.com/aws/en/dev-tools/bundles/settings
- 배포 모드 (development/production): https://docs.databricks.com/aws/en/dev-tools/bundles/deployment-modes
- 변수 (`--var`, `BUNDLE_VAR_`): https://docs.databricks.com/aws/en/dev-tools/bundles/variables
- CLI bundle 명령: https://docs.databricks.com/aws/en/dev-tools/cli/bundle-commands
