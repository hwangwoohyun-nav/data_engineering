# 15. 무결성, 암호화, 운영

**한 줄 요약**: Parquet 은 기본적으로 **손상을 잡지 못한다** — footer 에도 페이지에도 체크섬이 없고(snappy 도 없고, zstd 는 구조가 깨질 때만), 틀린 값이나 틀린 프루닝이 오류 없이 나온다. 잡으려면 쓸 때 `write_page_checksum=True`, 읽을 때 `page_checksum_verification=True` 를 **둘 다** 켜거나, 모듈러 암호화(AES-GCM) 로 인증 태그를 얻는다. 운영 면에선 `ParquetWriter` 호출 = row group, 스트리밍 읽기의 피크 메모리는 통째 읽기의 1/6, 디코딩은 열·row group 병렬.

## 핵심 개념
### 무결성
| 손상 | 잡히나 |
|---|---|
| 파일 잘림 | ○ `Parquet magic bytes not found in footer` |
| 비압축 페이지 바이트 | × 값 하나 조용히 변경 |
| snappy 페이지 바이트 | × 조용히 변경 |
| zstd 페이지 바이트 | △ 위치에 따라 `Data corruption detected`/`Unexpected end of stream`/`Index not in dictionary bounds` 또는 조용히 5 개 변경 — 프레임에 content checksum 이 없다 |
| footer 통계 | × 체크섬 없음. `max` 를 40000 으로 바꾸면 `filters=[("id","=",45000)]` 가 **0 행** (08장 프루닝이 틀린 통계를 믿는다) |
| 페이지 crc (`write_page_checksum=True`) | ○ `page_checksum_verification=True` 일 때만 `CRC checksum verification failed for page_ordinal 0`. 파일에 crc 가 없으면 검증 옵션은 무력, 검증을 안 켜면 crc 가 있어도 무력 |
- crc 는 `PageHeader.crc`(필드 4) 에 **압축된 페이지 본문**의 CRC-32(`zlib.crc32`) 로 들어간다. 페이지당 5 바이트쯤.
- 객체 저장소(S3 ETag/체크섬) 와 전송 계층이 바이트 손상을 대부분 막아 주지만, 메모리/디스크 bit flip 이나 잘못 이어 붙인 파일은 Parquet 수준에서 못 잡는다. "읽혔다 = 맞다" 가 아니다.

### 모듈러 암호화 (parquet-cpp `pyarrow.parquet.encryption`)
- `CryptoFactory(kms_client_factory)` + `KmsConnectionConfig` + `EncryptionConfiguration(footer_key=…, column_keys={"마스터키": ["v","s"]}, encryption_algorithm="AES_GCM_V1", plaintext_footer=False, data_key_length_bits=128)` → `write_table(encryption_properties=…)`. KMS 클라이언트는 `wrap_key/unwrap_key` 두 메서드(테스트는 XOR 더미). 파일마다 DEK 를 만들고 KEK 로 이중 감싸(`doubleWrapping`) 키 재료 JSON(`masterKeyID`, `wrappedDEK`, `wrappedKEK`) 을 footer 에 넣는다 (`internalStorage: true`).
- **암호화 footer**: 매직이 `PARE`. 키 없이는 `read_metadata` 도 안 된다. 크기 증가는 페이지당 nonce 12 + tag 16 수준(100k 행 3 열에 2.7 KB). 변조(`Failed decryption finalization`) 와 틀린 키(같은 오류) 를 GCM 태그로 잡는다 — 무결성 검사를 덤으로 얻는다.
- **평문 footer** (`plaintext_footer=True`): 매직 `PAR1`, footer 뒤에 28 바이트 서명(nonce + tag) 이 붙어 `footer_signing_key_metadata` 로 검증. 평문 열(`id`) 은 통계도 보이고 키 없이 읽힌다. 암호화 열은 `ColumnChunk.crypto_metadata`(ENCRYPTION_WITH_COLUMN_KEY{path, key_metadata}) + `encrypted_column_metadata` 를 갖고, 읽으면 `Cannot decrypt ColumnMetadata`. 키 없이 **`metadata.row_group(0).column(1).statistics` 를 만지면 프로세스가 abort(-6)** 한다 (C++ 예외가 noexcept 경계를 넘는다, 27.0).
- 열 단위로 키를 달리 줄 수 있어(PII 열만 별도 키) 컬럼 프루닝·프레디킷 푸시다운(평문 열 통계) 과 공존한다.

### 운영
- **`ParquetWriter`**: `write_table`/`write_batch` **호출 하나 = row group 하나**(버퍼링 없음). 1000 행 배치 50 번 → row group 50 개(03장 함정). 큰 테이블은 `row_group_size=` 로 쪼갠다(4000/4000/2000). 스키마가 다르면 `ValueError: Table schema does not match`. `close()` 전엔 footer 가 없어 `magic bytes not found` — 중단된 쓰기는 "짧은 파일" 이 아니라 "못 읽는 파일" 이다(그래서 테이블 포맷은 커밋 로그를 둔다, 14장). `w.writer.metadata` 로 닫은 뒤 FileMetaData 를 얻는다(12장 `_metadata`).
- **스레드**: `use_threads=True`(기본) 는 열·row group 단위 병렬 디코딩. 8 열 × 2M 행 zstd 136 MB: 단일 0.07 s → 병렬 0.01 s(48 코어), `pa.set_cpu_count(2)` 면 0.06 s. I/O 스레드는 `pa.io_thread_count()` 8(`set_io_thread_count`), 09장 pre_buffer 와 짝.
- **메모리 풀**: 기본 backend `mimalloc`(`supported_memory_backends` = mimalloc/jemalloc/system, env `ARROW_DEFAULT_MEMORY_POOL`). `proxy_memory_pool` 로 특정 읽기의 할당을 센다: 결과 130 MB, 피크 149 MB(디코딩 버퍼), `del` 하면 `bytes_allocated 0`. `iter_batches(batch_size=100_000)` 피크 23 MB vs `read()` 144 MB — 큰 파일은 스트리밍이 메모리 상한을 만든다. 풀에 돌아간 메모리가 OS 로 가는지는 allocator 정책(`release_unused`, `jemalloc_set_decay_ms`).

## 헷갈렸던 점 / 함정
- "압축 코덱이 체크섬을 해 준다" 는 반만 맞다. snappy 는 전혀 없고, zstd 도 pyarrow 가 쓰는 프레임엔 content checksum 이 없어 구조적으로 깨질 때만 터진다.
- 평문 footer 암호화 파일을 키 없는 코드(모니터링, 카탈로그 크롤러) 가 열어 열 통계를 순회하면 **프로세스가 죽는다**. 평문 열만 보거나 `try` 로는 못 막는다(abort).

## 오해 → 실제
- **오해**: zstd 페이지는 바이트가 깨지면 항상 `Data corruption detected` 로 실패한다.
  **실제**: 같은 페이지에서 offset 50 은 오류, 500 은 값 5 개 조용히 변경. `test_what_corruption_is_and_is_not_caught`.
- **오해**: 키 없이 암호화 열의 통계에 접근하면 예외가 날 것이다.
  **실제**: `read_table(columns=["v"])` 는 `OSError` 지만 `statistics` 프로퍼티는 abort(-6). `test_modular_encryption_plaintext_footer`.

## 대응 테스트
- [tests/test_15_integrity_encryption.py](../tests/test_15_integrity_encryption.py)

## 참고
- 페이지 crc: https://github.com/apache/parquet-format/blob/master/README.md#checksumming
- 모듈러 암호화 스펙: https://github.com/apache/parquet-format/blob/master/Encryption.md
- pyarrow 암호화 API: https://arrow.apache.org/docs/python/parquet.html#parquet-modular-encryption-columnar-encryption
- 메모리 풀/스레드: https://arrow.apache.org/docs/python/memory.html , https://arrow.apache.org/docs/python/api/memory.html
