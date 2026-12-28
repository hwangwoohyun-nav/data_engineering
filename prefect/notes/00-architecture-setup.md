# 00. 아키텍처, 설치, 서버, 설정/프로필

**한 줄 요약**: Prefect 3 는 "플로우를 실행하는 파이썬 프로세스(클라이언트 SDK)" 와 "실행을 기록·조정하는 API 서버(+DB, UI, 백그라운드 서비스)" 로 나뉜다. 클라이언트는 `PREFECT_API_URL` 로 서버를 찾고, URL 이 없으면 임시 서버를 스스로 띄운다(ephemeral).

## 핵심 개념

### 구성 요소
| 구성 요소 | 역할 | 이 주제에서 |
|---|---|---|
| 클라이언트 SDK (`prefect` 패키지) | `@flow`/`@task` 를 실행하면서 flow run / task run / 상태 / 로그를 API 에 기록 | 테스트 프로세스 |
| API 서버 (`prefect server start`, FastAPI) | REST API(`/api/...`) + UI(`/`) + 백그라운드 서비스 | `tests/conftest.py` 가 `127.0.0.1:14200` 에 띄움 (SQLite, `PREFECT_HOME=prefect/.prefect`) |
| DB | 기본 SQLite(`$PREFECT_HOME/prefect.db`, WAL), 운영은 PostgreSQL 14.9+ (`pg_trgm`) | SQLite |
| 백그라운드 서비스 | 스케줄러, 늦은 실행 표시, 취소 정리, 이벤트 영속화, 자동화 트리거, foreman(워커 상태) … | `prefect.toml` 로 주기를 5초로 줄임 |
| 워커 (`prefect worker start`) | work pool 을 폴링해 배포된 플로우를 인프라(프로세스/Docker/k8s) 에서 실행 | 10/14장 |

- 플로우를 **직접 호출**하면 그 프로세스가 곧 실행 엔진이고 서버는 기록만 한다 (Airflow 처럼 스케줄러가 태스크를 밀어 넣는 구조가 아니다). 서버가 실행을 "시키는" 건 배포(Deployment) + 워커 조합일 때뿐이다 (09~10장).
- REST API: `/api/health` → `true`, `/api/version` → REST API 버전(`0.8.4`), `/api/admin/version` → 서버 패키지 버전(`3.9.9`), `/api/admin/settings` → 서버 설정 전체(비밀은 `**********`). OpenAPI 문서는 `/docs`.
- 클라이언트와 서버 버전은 같게 둔다(옛 클라이언트→새 서버는 되지만 반대는 422 가 날 수 있다). `prefect version` 이 `Server type: server|ephemeral|cloud` 를 알려 준다.

### 설정(Settings) 소스와 우선순위
환경 변수 > cwd 의 `.env` > cwd 의 `prefect.toml` > cwd 의 `pyproject.toml [tool.prefect]` > 활성 프로필(`profiles.toml`) > 기본값.
- 설정 이름은 pydantic 트리(`api.url`, `server.services.scheduler.loop_seconds`) 이고 환경 변수는 `PREFECT_` + 경로를 `_` 로 이은 것(`PREFECT_SERVER_SERVICES_SCHEDULER_LOOP_SECONDS`).
- `prefect config view --show-sources` 가 각 값의 출처(`from env` / `from prefect.toml` / `from profile`) 를 보여 준다. `prefect config set` 은 **활성 프로필**에 쓴다(`--profile NAME` 으로 다른 프로필).
- 프로필: `profiles.toml` 안의 이름 붙은 설정 묶음, 한 번에 하나만 활성. 설치 직후엔 `ephemeral` 프로필(`PREFECT_SERVER_EPHEMERAL_ENABLED=true` 만 있음) 이 활성이다. `prefect profile create|use|inspect|delete|ls`.
- 파이썬: `get_current_settings()`, 블록 안에서만 바꾸는 `temporary_settings({PREFECT_LOGGING_LEVEL: "ERROR"})`.
- 이 주제는 `~/.prefect` 를 쓰지 않도록 `PREFECT_HOME`/`PREFECT_PROFILES_PATH`/`PREFECT_LOCAL_STORAGE_PATH` 를 `prefect/.prefect/` 로 준다. 서버 서비스 주기는 `prefect/prefect.toml` 에 두고 서버를 그 디렉터리에서 띄운다(클라이언트에는 무해한 `server.*` 설정).

### Ephemeral 모드
`PREFECT_API_URL` 이 없고 `server.ephemeral.enabled=true`(기본 프로필) 면, 플로우를 호출한 순간 클라이언트가 `Starting temporary server on http://127.0.0.1:<임의 포트>` 로 서버를 subprocess 로 띄우고 끝나면 내린다. 임시 서버도 `$PREFECT_HOME/prefect.db` 를 쓰므로 기록은 남는다(스케줄러 같은 주기 서비스는 돌리지 않는다). 끄면(`PREFECT_SERVER_EPHEMERAL_ENABLED=false`) 오프라인 실행 같은 건 없고 `ValueError: No Prefect API URL provided`.

### DB 와 마이그레이션
Alembic 으로 관리하고 서버 시작 때 자동 적용된다. `prefect server database upgrade|downgrade|reset`. 테이블: `flow`, `flow_run`, `flow_run_state`, `task_run`, `deployment`, `work_pool`, `work_queue`, `block_document`, `variable`, `events`, `automation`, `artifact`, `log`, `alembic_version` …

## 헷갈렸던 점 / 함정
- `prefect server services ls` 는 **메시징 consumer 서비스**(TaskRunRecorder, EventPersister, ReactiveTriggers, Actions, Distributor…) 만 보여 준다. 스케줄러·늦은 실행·취소 정리·foreman 같은 주기 루프는 3.9 에서 [docket](https://github.com/chrisguidry/docket) 의 `Perpetual` 작업(`prefect.server.services.perpetual_services` 레지스트리, 기본 브로커 `memory://`, 다중 서버/HA 는 Redis) 으로 옮겨가 목록에 없다.
- Prefect 는 cwd 의 `.env` 를 설정으로 읽는다. 다른 용도의 `.env`(비밀번호 등) 가 있는 디렉터리에서 `prefect` 를 돌리면 `PREFECT_*` 줄이 섞여 들어갈 수 있다.
- `scripts/server.sh down` 처럼 SIGTERM 을 보내면 서버가 우아하게 내려가는 데 몇 초 걸린다. 바로 `/api/health` 를 보면 아직 살아 있으므로 내려갈 때까지 기다려야 한다 (안 기다리면 "already up" 으로 옛 서버를 계속 쓴다 — 실제로 한 번 겪었다).
- ephemeral 서버는 SQLite 를 다른 프로세스와 같이 쓰면 `database is locked` 로그가 난다(telemetry heartbeat). 실행 자체는 된다.
- 테스트의 CLI 호출은 `COLUMNS=250` 을 준다. rich 표가 터미널 폭에 맞춰 셀을 `…` 로 자르기 때문이다.

## 오해 → 실제
- **오해**: `prefect server services ls` 에 Scheduler, MarkLateRuns 가 나올 것이다.
  **실제**: consumer 서비스만 나온다. 주기 서비스는 docket Perpetual 레지스트리(`get_perpetual_services()`) 에 있고, `ephemeral=True` 목록에는 스케줄러가 빠진다 (`test_server_services_list`).
- **오해**: `client.api_version()` 은 `/api/version` 의 REST API 버전(`0.8.4`) 을 돌려줄 것이다.
  **실제**: `/admin/version` 을 읽어 서버 패키지 버전 `3.9.9` 를 돌려준다 (`test_python_client`).
- **오해**: `client.api_url` 은 설정 문자열 그대로일 것이다.
  **실제**: `httpx.URL` 이고 끝에 `/` 가 붙는다 (`test_python_client`).

## 대응 테스트
- [tests/test_00_architecture_setup.py](../tests/test_00_architecture_setup.py)

## 참고
- 설정과 프로필: https://docs.prefect.io/v3/concepts/settings-and-profiles
- 설정 레퍼런스: https://docs.prefect.io/v3/api-ref/settings-ref
- 자체 호스팅 서버: https://docs.prefect.io/v3/concepts/server , https://docs.prefect.io/v3/how-to-guides/self-hosted/server-cli
- 서버 확장(Redis/docket/다중 서버): https://docs.prefect.io/v3/advanced/self-hosted
