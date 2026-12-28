# 04. 결과(Result) 영속화와 직렬화

**한 줄 요약**: 플로우/태스크의 반환값은 기본적으로 프로세스 안에만 있다. `persist_result=True`(또는 `PREFECT_RESULTS_PERSIST_BY_DEFAULT`) 를 켜면 직렬화해 저장소(기본 `PREFECT_RESULTS_LOCAL_STORAGE_PATH`) 에 쓰고 서버 상태의 `data` 에 참조를 남겨, 나중에 API 로 읽거나 재시도/캐시/트랜잭션에 재사용한다.

## 핵심 개념

### 켜는 방법 (아무거나 하나면 켜진다)
- 전역: `PREFECT_RESULTS_PERSIST_BY_DEFAULT=true`, 태스크만: `PREFECT_TASKS_DEFAULT_PERSIST_RESULT`.
- 데코레이터: `persist_result=True` / `result_storage=` / `result_storage_key=` / `result_serializer=` / `cache_policy=` / `cache_key_fn=` 중 하나라도 주면 그 태스크는 영속화.
- 플로우에 켜면 그 안의 태스크에도 기본 적용되고, 태스크의 명시적 `persist_result=False` 가 이긴다.
- 서버 기본 저장소(beta): `prefect experimental result-storage set <block slug>`.

### 어디에, 어떤 이름으로
- 기본 `LocalFileSystem`: `$PREFECT_RESULTS_LOCAL_STORAGE_PATH` (이 주제는 `prefect/.prefect/storage`). 파일 내용은 **base64(직렬화 바이트)** 하나뿐이고 메타데이터(`storage_key`, `serializer`, `expiration`, `prefect_version`, `storage_block_id`) 는 서버 상태 `data` 에 있다.
- 파일 이름: 플로우는 uuid, 태스크는 캐시 키(05장) 또는 `result_storage_key="hello-{parameters[name]}.pickle"` 템플릿(`prefect.runtime` 값과 파라미터 사용 가능). 같은 키의 파일이 있으면 태스크를 실행하지 않고 읽어 `Cached` 상태가 된다.
- `result_storage="local-file-system/<블록 이름>"` 처럼 저장된 filesystem 블록을 참조하면(문자열 참조는 런타임에 해석) 그 basepath 에 쓰고 `storage_block_id` 가 채워지며 `storage_key` 는 블록 기준 상대 경로가 된다. S3/GCS 블록은 integration 패키지.
- 일회용 인프라(Docker/k8s) 에선 로컬 저장소가 런 사이에 공유되지 않으니 원격 블록이나 공유 볼륨을 쓴다.

### 직렬화기
`result_serializer`: `pickle`(기본, cloudpickle) / `json` / `compressed/pickle` / `compressed/json`(lzma). JSON 은 사람이 읽을 수 있고 `prefect_json_object_encoder` 가 datetime/set/pydantic 같은 타입을 `{"__class__": "builtins.set", "data": [...]}` 로 태그해 복원한다. 기본값은 `PREFECT_RESULTS_DEFAULT_SERIALIZER`.

### 읽기와 재사용
- API 로 읽은 런의 `state.result()` 는 영속화돼 있을 때만 값을 돌려주고, 아니면 `MissingResult`. 실패한 런은 예외 객체가 영속화돼 `.result()` 가 같은 예외를 다시 던진다 (`raise_on_failure=False` 면 예외 객체).
- 플로우 재시도 때 영속화된 서브플로우/태스크는 결과를 재사용한다(태스크는 `Cached`, 서브플로우는 자식 런을 새로 만들지 않음). 비영속은 다시 돈다.

## 헷갈렸던 점 / 함정
- 영속화를 안 켜도 상태 객체의 `data.metadata.storage_key` 는 채워져 있다(쓸 위치만 계산). 파일이 실제로 있는지는 저장소 디렉터리나 서버 상태 `data` 가 null 인지로 본다.
- 파일 이름은 `result_storage_key` 가 `cache_key_fn` 보다 우선한다. 키 충돌 = 캐시 히트이므로 템플릿에 파라미터를 꼭 넣는다.
- 블록 문서 DELETE 가 가끔 503 (SQLite 잠금 추정) 을 돌려줘 테스트는 재시도한다.
- 저장소 디렉터리는 자라기만 한다 (만료가 없으면 영원히). 정리는 사용자 몫.

## 오해 → 실제
- **오해**: JSON 직렬화기는 set 을 못 써서 플로우가 실패한다.
  **실제**: `{"__class__": "builtins.set", "data": [1, 2]}` 로 인코딩하고 복원한다 (`test_serializers`).
- **오해**: 부모 재시도 때 서브플로우 링크 task run 도 시도마다 생긴다.
  **실제**: 링크 task run 은 하나뿐이다. 비영속 자식은 새 자식 런이 돌지만 링크는 재사용된다 (`test_flow_retry_reuses_persisted_results`).
- **오해**: 플로우가 실패 상태(State) 를 반환한 런을 API 로 읽어 `.result(raise_on_failure=False)` 하면 예외가 온다.
  **실제**: 반환한 State 객체가 온다. 예외를 받으려면 플로우 본문에서 예외가 나야 한다 (`test_failed_result_is_the_exception`, 플로우를 그렇게 바꿨다).

## 대응 테스트
- [tests/test_04_results.py](../tests/test_04_results.py), 플로우 정의 [flows/04_results.py](../flows/04_results.py)

## 참고
- 결과 영속화: https://docs.prefect.io/v3/advanced/results
- 설정 레퍼런스(results.*): https://docs.prefect.io/v3/api-ref/settings-ref#results
