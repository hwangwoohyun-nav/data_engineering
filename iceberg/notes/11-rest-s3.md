# 11. REST 카탈로그와 S3

한 줄 요약: REST 카탈로그는 "테이블 이름 → metadata.json 포인터" 를 **HTTP 서버**가 들고 있고 포인터 교체(커밋 요구조건 검사)도 서버가 한다. 데이터·manifest·metadata.json 은 클라이언트가 **S3 에 직접** 쓴다. 그래서 어떤 언어/엔진이든 HTTP 와 S3 만 되면 같은 테이블을 쓴다.

## 환경

- `docker compose up -d` → `apache/iceberg-rest-fixture:1.10.1`(`:18181`) + `rustfs/rustfs:1.1.0`(S3, `:19100`). 자격 증명은 `.env` (`.env.example` 복사). 버킷 `warehouse` 는 테스트 픽스처가 만든다.
- pyiceberg: `load_catalog("rest", type="rest", uri=..., **{"s3.endpoint":..., "s3.access-key-id":..., "s3.secret-access-key":..., "s3.region": "us-east-1"})`. `s3.*` 속성은 FileIO(pyarrow S3) 용이고 카탈로그 호출과는 무관하다.
- 테스트마다 고유 네임스페이스를 만들고 끝나면 `purge_table` + `drop_namespace`. 서비스가 없으면 그 장만 skip.

## 핵심 개념

- **GET /v1/namespaces/{ns}/tables/{t}** 는 `metadata-location` 과 **metadata.json 내용 전체**를 돌려준다. 클라이언트는 S3 에서 metadata.json 을 다시 읽지 않아도 된다 (sqlite 카탈로그는 포인터만 주고 파일은 클라이언트가 읽는다).
- **누가 무엇을 쓰나**: `create_table` 의 첫 metadata.json 은 **서버**가 S3 에 쓴다 (서버의 자격 증명). `append` 의 parquet/avro/새 metadata.json 은 **클라이언트**가 쓰고, 마지막에 서버에 "이 metadata 로 바꿔 달라" 고 POST 한다. 그래서 클라이언트의 S3 secret 이 틀려도 네임스페이스 조회·테이블 생성은 되고 append 에서 `OSError` 가 난다.
- **동시성은 08장과 같다**: 서버가 요구조건을 검사해 409 를 주면 pyiceberg 가 자동 재시도(rebase). `commit.retry.num-retries=0` 이면 `CommitFailedException`.
- **drop vs purge**: `drop_table` 은 카탈로그 항목만 지운다. S3 의 파일은 전부 남고 `StaticTable.from_metadata(옛 포인터, properties=s3 설정)` 로 여전히 읽힌다. `purge_table` 은 파일까지 지운다.
- **rename** 은 카탈로그의 이름만 바꾼다. `location()` 은 옛 경로 그대로.
- `create_table(..., location="s3://warehouse/custom/...")` 로 경로를 지정할 수 있다. 기본은 `<warehouse>/<ns>/<table>`.
- S3 의 parquet 은 평범한 parquet 이다. `pyarrow.parquet.read_table(경로, filesystem=s3fs)` 로 바로 읽힌다.

## 실습 순서

1. 테이블 생성 직후 S3 에 metadata.json 하나뿐인지, REST GET 응답에 metadata 가 통째로 오는지.
2. 두 카탈로그 인스턴스(두 클라이언트)로 번갈아 커밋.
3. 재시도 끄고 충돌.
4. drop 뒤 파일 수·StaticTable 읽기, purge 뒤 파일 0.
5. rename, 틀린 secret, 사용자 지정 location.

## 헷갈렸던 점 / 함정

- `iceberg-rest-fixture` 는 테스트용이다 (인메모리 카탈로그, 컨테이너 재시작 시 테이블 목록이 사라진다. S3 의 파일은 남는다). 운영은 Polaris/Lakekeeper/Nessie/Gravitino/Unity 같은 REST 구현을 쓴다.
- 서버 쪽 S3 설정은 `CATALOG_S3_ENDPOINT=http://rustfs:9000`(컨테이너 네트워크), 클라이언트 쪽은 `http://127.0.0.1:19100`(호스트). 같은 버킷을 다른 주소로 본다. 서버는 `CATALOG_S3_PATH__STYLE__ACCESS=true` 가 필요하다 (버킷을 호스트명에 넣지 않게).
- `.env` 는 커밋하지 않는다. docker compose 와 테스트가 같은 파일을 읽는다.
- `drop_table` 후 S3 에 남는 파일은 아무도 안 가리키는 쓰레기가 된다. purge 할지 먼저 정하고 지운다.

## 오해 → 실제

- 이 장의 예측(서버가 metadata 를 통째로 돌려줌, 틀린 secret 으로도 create_table 은 됨, drop 은 파일을 남김, rename 은 파일을 안 옮김) 은 모두 맞았다.

## 스스로 답해볼 질문

- sqlite 카탈로그와 REST 카탈로그는 무엇이 다른가? → 포인터를 누가 들고 있고 누가 바꾸느냐. sqlite 는 파일 하나라 한 머신/한 언어, REST 는 HTTP 라 여러 엔진·여러 머신. 테이블 포맷(S3 의 파일) 은 완전히 같다.
- 클라이언트가 S3 에 직접 쓰는 게 왜 중요한가? → 서버가 데이터 I/O 병목이 아니다. 대신 클라이언트마다 S3 자격 증명이 필요하다 (REST 의 credential vending 이 이를 해결).
- 서버가 죽으면? → 읽기는 마지막으로 안 포인터 + S3 로 가능(StaticTable). 커밋은 불가.

## 대응 테스트

- [tests/test_11_rest_s3.py](../tests/test_11_rest_s3.py)

## 참고

- Iceberg REST Catalog OpenAPI 스펙: https://github.com/apache/iceberg/blob/main/open-api/rest-catalog-open-api.yaml
- iceberg-rest-fixture 이미지: https://hub.docker.com/r/apache/iceberg-rest-fixture
- pyiceberg REST 카탈로그 설정: https://py.iceberg.apache.org/configuration/#rest-catalog
- pyiceberg S3 FileIO 설정: https://py.iceberg.apache.org/configuration/#s3
