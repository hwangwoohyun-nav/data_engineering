# 09. 저장 엔진과 영속성

**한 줄 요약**: 네임스페이스마다 저장 엔진을 고른다. `device`(파일/SSD, 영속) 는 쓰기를 8MiB **write block** 에 모아 flush 하고 삭제된 공간은 **defrag** 가 되찾는다. `memory` 는 재시작하면 빈다. CE 는 언제나 **cold start**(디바이스를 읽어 인덱스 재구축) 라 **비내구 삭제·truncate 된 레코드가 되살아난다**(좀비). 영구 삭제(tombstone) 는 EE 전용이라 CE 에선 25 `ENTERPRISE_ONLY`.

## 핵심 개념
- **엔진과 레이아웃** (`test_engines_and_layout`): `storage-engine device { file … filesize 2G }` / `storage-engine memory { data-size 512M }`(memory 도 stripe 로 쪼갠다). 인덱스는 CE 에선 `index-type mem`/`sindex-type mem` 만. 7.1+ write block 은 **8MiB 고정**(`write-block-size` 설정 없음) 이라 2GiB 파일 = 256 블록(`free_wblocks`). 파일은 sparse 라 `ls`/`stat` 은 2GiB, `du` 는 한 번이라도 쓴 블록만(갓 만든 파일은 수십 MB; truncate/삭제로 비워진 블록은 다시 쓰일 뿐 반납되지 않아 오래 쓴 서버는 2GiB 에 가까워진다). 인덱스 엔트리는 레코드당 **64B**(`index_used_bytes = 64 × objects`), 레코드는 **16B 정렬**(bin 하나 int 는 64B, 100자 문자열은 176B). `max-record-size` 1MiB(01장).
- **쓰기 경로** (`test_writes_land_in_blocks_and_deletes_do_not_erase`): `commit-to-device false` 라 쓰기는 메모리의 현재 블록에 들어가며 ack 되고, 블록이 차면(`writes`) 또는 `flush-max-ms 1000` 마다(`partial_writes`) 디스크로 간다. CE 는 압축/암호화가 없어 `grep` 으로 디스크에서 평문이 보인다. **삭제는 인덱스 엔트리만 제거**하고 데이터는 그대로 남는다. `durable_delete` 정책은 CE 에서 25.
- **defrag** (`test_defrag_needs_blocks_out_of_post_write_cache`): 블록의 살아 있는 비율이 `defrag-lwm-pct`(50) 아래로 떨어지면 `defrag_q` 에 들어가고, defrag 스레드가 살아 있는 레코드를 자기 블록으로 옮겨 쓴(`defrag_reads`/`defrag_writes`) 뒤 옛 블록을 free 큐로 돌린다. 단 **`post-write-cache`(256MB) 안에 있는 블록은 후보가 아니다** — 작은 실습 데이터는 전부 캐시 안이라 아무리 지워도 defrag 가 안 보인다. `post-write-cache=0` 으로 바꾸면 수 초 안에 `free_wblocks` 가 돌아온다.
- **cold start** (`test_cold_start_resurrects_non_durable_deletes`): 재시작 로그 `{test} beginning cold start` → `reading device to load index`. 디스크의 모든 레코드 복사본을 읽어 최신 것을 인덱스에 넣으므로: device 데이터는 유지, **비내구 삭제·truncate 된 레코드는 부활**(이전 모듈이 지운 것까지 돌아와 objects 가 늘어난다), **만료(void-time 지남) 는 걸러진다**, memory 네임스페이스는 빈다, `set-config` 로 바꾼 셋 설정은 사라진다(설정 파일만 영구). sindex 정의·UDF·truncate 기록은 **SMD**(`/opt/aerospike/smd/*.smd`) 에 있어 유지되지만 CE 의 truncate.smd 는 cold start 에서 레코드를 거르지 못한다(EE 만 durable).

## 헷갈렸던 점 / 함정
- 좀비 방지책은 CE 엔 없다. 재시작 뒤 지운 데이터가 돌아오는 게 싫으면 (1) 삭제 대신 TTL 로 만료시키거나 (2) `cold-start-empty true` 로 빈 노드로 올려 복제본에서 채우거나 (3) EE durable delete.
- 복제 지연 없는 단일 노드라도 flush 전(1초 내) 에 지우면 디스크에 복사본이 없어 부활하지 않는다. 실험은 `sleep(1.5)` 뒤 지운다.
- asd 로그는 stderr 로 나온다. `docker logs` 를 stdout 만 잡으면 비어 보인다.
- `docker restart` 2~3초면 올라오고 Python 클라이언트는 tend 로 재접속하지만, 첫 요청까지 `info_random_node("status")` 로 기다린다.
- 32비트 정렬 때문에 작은 레코드는 bin 값보다 메타가 크다(int 하나 = 64B). 용량 계획은 레코드 수 × 64B(인덱스) + 정렬된 데이터로.

## 오해 → 실제 (테스트로 확인)
- **오해**: 80% 를 지우면 바로 defrag 가 돌아 블록이 돌아온다.
  **실제**: post-write-cache 안의 블록은 제외라 8초를 기다려도 변화 없음. 캐시를 0 으로 해야 보인다. (`test_defrag_needs_blocks_out_of_post_write_cache`)
- **오해**: truncate 는 SMD 에 기록되니 재시작 뒤에도 지워진 상태다.
  **실제**: CE 에선 truncate 한 셋의 레코드가 cold start 에 돌아온다(FAQ 명시). (`test_cold_start_resurrects_non_durable_deletes`)
- **오해**: `set-config` 로 바꾼 셋의 default-ttl 은 SMD 에 저장된다.
  **실제**: 재시작하면 0 으로 돌아간다. (같은 테스트)
- **오해**: `durable_delete=True` 는 CE 에서 조용히 무시된다.
  **실제**: 25 `AEROSPIKE_ERR_ENTERPRISE_ONLY`. (`test_writes_land_in_blocks_and_deletes_do_not_erase`)

## 대응 테스트
- [tests/test_09_storage_persistence.py](../tests/test_09_storage_persistence.py)

## 참고
- Defragmentation(defrag-lwm-pct, post-write-cache 제외, 8MiB 블록): https://aerospike.com/docs/database/manage/namespace/storage/defrag/
- Durable deletes(비내구 삭제는 인덱스 엔트리만, cold start 부활, EE 전용, 25): https://aerospike.com/docs/database/learn/architecture/durable-deletes/
- FAQ(CE truncate 는 cold start 에 되돌아옴): https://aerospike.com/docs/database/reference/faq/
- 설정 레퍼런스(storage-engine device/memory, filesize, data-size, flush-max-ms, post-write-cache, commit-to-device, cold-start-empty): https://aerospike.com/docs/database/reference/config/
- 메트릭(free_wblocks, writes, partial_writes, defrag_*, index_used_bytes): https://aerospike.com/docs/database/reference/metrics/
- Buffering and Caching in Aerospike(지원 문서): https://support.aerospike.com/hc/en-us/articles/49938335148315-Buffering-and-Caching-in-Aerospike
