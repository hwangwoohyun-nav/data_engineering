# 14. shared-data 모드: 저장과 계산의 분리

**한 줄 요약**: `RUN_MODE=shared_data` 로 띄운 StarRocks 는 테이블 데이터를 **스토리지 볼륨(S3)** 에 쓰고, BE(CN) 의 로컬 디스크는 **datacache** 로만 쓴다. 테이블을 만들려면 기본 스토리지 볼륨이 있어야 하고(`CREATE STORAGE VOLUME` + `SET ... AS DEFAULT`), `replication_num` 은 받아들여지지만 tablet 복제본은 없다(내구성은 S3 의 몫). PK 테이블/UPDATE/동기 MV 같은 기능은 그대로 쓴다.

## 핵심 개념
- **모드는 처음 기동 때 결정**: allin1 이미지는 `RUN_MODE=shared_data` 환경 변수로 fe.conf 에 `run_mode=shared_data`, `cloud_native_meta_port=6090`, `enable_load_volume_from_conf=false` 를 덧붙인다. 한 번 만들어진 meta 는 모드를 바꿀 수 없고(shared-nothing ↔ shared-data 전환 불가), 그래서 두 번째 컨테이너(`docker-compose.shared-data.yml`, MySQL `127.0.0.1:19031`) 로 띄운다. `ADMIN SHOW FRONTEND CONFIG LIKE 'run_mode'` 로 확인.
- **스토리지 볼륨**: `CREATE STORAGE VOLUME v TYPE = S3 LOCATIONS = ('s3://bucket/prefix') PROPERTIES ("aws.s3.endpoint"=..., "aws.s3.region"=..., "aws.s3.access_key"/"secret_key", "aws.s3.enable_path_style_access"="true", "aws.s3.use_aws_sdk_default_behavior"="false", "aws.s3.use_instance_profile"="false")`. 생성 시 접근 검사(임시 파일 쓰고 지우기)를 하므로 접두사 객체가 생긴다. `DESC STORAGE VOLUME` 은 키를 `******` 로 가린다. 기본 볼륨이 없으면 `CREATE DATABASE` 부터 "The default storage volume does not exist" 로 실패하고, 기본 볼륨은 `DROP` 할 수 없다. DB/테이블 단위로 `PROPERTIES ('storage_volume'='v')` 지정 가능.
- **데이터는 S3 에**: `information_schema.be_tablets.DATA_DIR` 이 `s3://bucket/prefix/<uuid>/db<id>/<table>/<partition>/`. 그 아래 `data/*.dat`(세그먼트), `meta/*.meta`(tablet 메타), `log/*.logs`, `SCHEMA_*`. `file_bundling=true`(기본) 라 한 적재의 여러 tablet 세그먼트가 **.dat 하나로 묶이고** 메타는 tablet 마다 하나.
- **로컬 디스크는 캐시**: BE 의 `storage/data` 는 0 바이트, `storage/datacache/` 만 자란다. `information_schema.be_datacache_metrics` 로 용량/상태, `SHOW PARTITIONS` 의 `EnableDataCache`, 테이블 속성 `datacache.enable`(끌 수 있음), `enable_async_write_back`(기본 false: 커밋 전에 S3 에 써야 한다).
- **shared-nothing 과 다른 점**: `SHOW CREATE TABLE` 에 `storage_volume`, `datacache.enable`, `enable_async_write_back`, `file_bundling`, `cloud_native_fast_schema_evolution_v2` 가 붙는다. `replication_num=3` 도 BE 1 대에서 통과하고 tablet 은 노드 하나에만 배정된다(복제본 개념이 없다). 삭제한 테이블의 S3 객체는 바로 사라지지 않는다(백그라운드 vacuum).
- **그대로인 것**: Primary Key 테이블과 UPDATE, 동기 MV, 파티션/버킷 DDL. (PK 테이블 위 동기 MV 금지, `count(*)` 만 있는 동기 MV 금지는 모드와 무관한 일반 규칙.)

## 헷갈렸던 점 / 함정
- 호스트의 root inotify 인스턴스 한도(`fs.inotify.max_user_instances=128`) 를 다른 컨테이너들이 다 쓰면 두 번째 FE 가 "User limit of inotify instances reached" 로 죽는다(BDB JE 의 파일 삭제 감지). `scripts/shared-data-up.sh` 가 meta 디렉터리에 `bdb/je.properties`(`je.log.detectFileDelete=false`) 를 미리 넣는다. 실패한 기동을 반복하면 meta 가 "current node is not added to the cluster" 상태로 망가지므로 `.starrocks/sd-*` 를 지우고 다시 띄운다.
- allin1 의 director 는 shared_data 에서도 `ALTER SYSTEM ADD BACKEND` 로 노드를 붙인다. `SHOW COMPUTE NODES` 는 비어 있고 `SHOW BACKENDS` 에 `StarletPort` 가 있는 노드로 보인다(healthcheck 도 그렇게).
- 두 compose 파일이 같은 프로젝트 이름(디렉터리)을 쓰므로 `docker compose -f docker-compose.shared-data.yml down` 이 공용 네트워크 `starrocks_default` 를 지우려 든다(사용 중이면 실패하고 넘어간다). 경고는 무시해도 된다.

## 오해 → 실제 (테스트로 확인)
- **오해**: 버킷 2 개 테이블에 적재하면 S3 에 `.dat` 가 tablet 마다 하나(2 개) 생긴다.
  **실제**: `file_bundling=true` 라 `.dat` 하나에 두 tablet 세그먼트가 묶이고 `.meta` 만 2 개. (`test_data_lives_in_s3_and_local_disk_is_only_cache`)
- **오해**: BE 1 대에서 `replication_num=3` 은 shared-nothing 처럼 거부된다.
  **실제**: 받아들인다. 복제는 S3 가 책임지고 tablet 은 노드 하나에 배정. (`test_shared_nothing_concepts_that_change`)

## 대응 테스트
- [tests/test_14_shared_data.py](../tests/test_14_shared_data.py) (`scripts/shared-data-up.sh` 로 띄운 컨테이너 `127.0.0.1:19031` + RustFS + `.env` 가 없으면 skip. 첫 실행이 기본 볼륨 `learn_default` 를 만든다)

## 참고
- shared-data 수동 배포: https://docs.starrocks.io/docs/deployment/deploy_shared_data_manually/
- shared-data 기능 지원 범위: https://docs.starrocks.io/docs/deployment/feature-support-shared-data/
- CREATE STORAGE VOLUME: https://docs.starrocks.io/docs/sql-reference/sql-statements/cluster-management/storage_volume/CREATE_STORAGE_VOLUME/
- Data Cache: https://docs.starrocks.io/docs/data_source/data_cache/
