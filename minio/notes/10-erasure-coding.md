# 10. Erasure Coding 과 드라이브 장애

**한 줄 요약**: MinIO 는 객체를 **데이터 샤드 M + 패리티 샤드 N** 으로 쪼개 erasure set 의 모든 드라이브에 하나씩 둔다(4 드라이브 기본 EC:2 → M=2,N=2, 저장 공간 2배). 드라이브가 몇 개 죽어도 **읽기는 M개, 쓰기는 N/2+1개** 샤드만 있으면 되고(`SlowDownRead/SlowDownWrite` 가 쿼럼 미달 응답), 빠진 샤드·비트롯(체크섬 불일치) 은 읽을 때 다른 샤드로 복원하며 `mc admin heal` 이 디스크를 고친다. 패리티는 `storage_class` 로 재시작 없이 바꾸되 새 객체부터 적용된다.

## 핵심 개념
- **배치** (`test_shard_layout_and_parity`): `server /data{1...4}` 는 드라이브 4개짜리 erasure set 하나. 2 MiB 객체는 드라이브마다 `xl.meta` + `<uuid>/part.1`(1 MiB + 비트롯 체크섬 64B) 이 생긴다. `xl.meta` 의 `EcM/EcN`(데이터/패리티 수), `EcBSize`(블록 1 MiB 단위로 인코딩), `EcDist`(객체 이름 해시로 도는 순열: 드라이브 i 가 어느 샤드를 갖는지), `EcIndex`(이 드라이브의 샤드 번호). 작은 객체(≤128 KiB) 는 샤드를 `xl.meta` 에 인라인하지만 역시 모든 드라이브에 EC 로 기록된다.
- **storage class**: `STANDARD` 의 기본 패리티는 드라이브 수에 따라 자동(4~5 → EC:2, 6~7 → EC:3, 8+ → EC:4), `REDUCED_REDUNDANCY` 는 EC:1. `mc admin config set storage_class standard=EC:n` 은 **동적**(재시작 불필요) 이지만 기존 객체는 그대로다(`test_storage_class_parity_is_dynamic`). 패리티는 드라이브 수의 절반을 넘을 수 없다("parity 3 should be less than or equal to 2"). 저장 효율 = M/(M+N): EC:2 는 50%, EC:1 은 75%.
- **쿼럼** (`test_read_write_quorum_with_drives_down`): 읽기는 데이터 샤드 수 M 개(= N 개까지 잃어도 읽힌다), 쓰기는 `드라이브/2 + 1`(패리티가 절반일 때; 일반적으로 M+1… 정확히는 `len/2+1` 이상) 이 살아 있어야 한다. 4 드라이브 EC:2 에서 2개가 죽으면 읽기 OK·쓰기 `SlowDownWrite`(HTTP 503, 버킷 생성도), 목록은 된다. EC:1 객체는 샤드 3개가 필요해 2개가 죽으면 `SlowDownReader`(`SlowDownRead`). 장애 중 쓴 객체는 살아 있는 드라이브에만 있고 복귀 뒤 heal 이 채운다.
- **드라이브 장애 감지**: 서버 프로세스가 못 읽는 드라이브는 `mc admin info` 에 `permission-denied`/`offline` 으로 표시된다(테스트는 root 로 `chmod 000`). 복귀도 자동 감지.
- **heal** (`test_heal_missing_shard_and_bitrot`): `mc admin heal <alias>/<bucket>[/<prefix>] [--recursive] [--scan deep]`. 결과는 JSON 줄(버킷/객체 항목, `before/after` 의 `missing`/`corrupted` 수). 샤드 디렉터리가 사라지면 `missing 1 → 0`, 비트롯은 일반 스캔은 못 보고 `--scan deep` 이 `corrupted 1 → 0` 으로 고친다. 읽기는 heal 전에도 정상(읽으면서 체크섬이 틀린 샤드를 버리고 복원). 백그라운드 스캐너도 느리게 heal 한다.
- **비트롯 보호**: 샤드마다 HighwayHash 체크섬(`CSumAlgo 1`) 을 블록 단위로 같이 써서, 디스크가 조용히 바이트를 바꾸면 읽을 때 잡아낸다. 이것이 RAID 와 다른 점(RAID 는 어느 쪽이 맞는지 모른다).

## 헷갈렸던 점 / 함정
- 쿼럼 미달 응답이 `InsufficientStorage` 가 아니라 **`SlowDownWrite`/`SlowDownRead`(503)** 다. 클라이언트는 재시도만 하다 끝나므로 `mc admin info` 의 offline 드라이브 수를 봐야 한다.
- 쓰기 쿼럼은 "패리티만큼 잃어도 된다" 가 아니다: EC:2/4 드라이브에서 2개를 잃으면 읽기는 되지만 쓰기는 안 된다(스플릿 브레인 방지).
- `mc admin heal` 기본 스캔은 **없는 샤드** 만 본다. 손상된 바이트는 `--scan deep`.
- storage_class 변경은 새 객체부터. 기존 객체의 패리티를 바꾸려면 다시 써야 한다.
- 호스트의 bind mount 디렉터리를 지우거나 바꿔서 드라이브 장애를 흉내 내면 mount 가 inode 를 잡고 있어 서버가 모른다. 권한을 바꾸는 쪽이 확실하다.

## 오해 → 실제 (테스트로 확인)
- **오해**: 패리티가 2면 드라이브 2개가 죽어도 읽기·쓰기 모두 된다.
  **실제**: 읽기만 된다. 쓰기는 `SlowDownWrite`. (`test_read_write_quorum_with_drives_down`)
- **오해**: `storage_class` 변경은 재시작이 필요하다.
  **실제**: 즉시 적용(새 객체부터). (`test_storage_class_parity_is_dynamic`)
- **오해**: `mc admin heal` 이 비트롯도 바로 고친다.
  **실제**: 기본 스캔은 `corrupted 0` 으로 지나가고 `--scan deep` 이어야 고친다. (`test_heal_missing_shard_and_bitrot`)
- **오해**: 작은 객체는 인라인이라 드라이브 하나에만 있다.
  **실제**: 모든 드라이브의 xl.meta 에 EC 샤드로 들어간다. (`test_shard_layout_and_parity`)

## 대응 테스트
- [tests/test_10_erasure_coding.py](../tests/test_10_erasure_coding.py) (`scripts/up.sh --profile ec`, 없으면 skip; 드라이브 권한을 바꿨다가 되돌린다)

## 참고
- Erasure coding 설계(소스 README): https://github.com/minio/minio/blob/RELEASE.2025-10-15T17-29-55Z/docs/erasure/README.md , storage class: https://github.com/minio/minio/blob/RELEASE.2025-10-15T17-29-55Z/docs/erasure/storage-class/README.md
- 아카이브 문서(패리티/쿼럼 표): https://github.com/minio/docs/blob/main/source/operations/concepts/erasure-coding.rst , 가용성: https://github.com/minio/docs/blob/main/source/operations/concepts/availability-and-resiliency.rst
- heal: https://github.com/minio/docs/blob/main/source/reference/minio-mc-admin/mc-admin-heal.rst , 비트롯: https://github.com/minio/minio/blob/RELEASE.2025-10-15T17-29-55Z/docs/bucket/README.md
- xl.meta 구조: https://github.com/minio/minio/blob/RELEASE.2025-10-15T17-29-55Z/cmd/xl-storage-format-v2.go
