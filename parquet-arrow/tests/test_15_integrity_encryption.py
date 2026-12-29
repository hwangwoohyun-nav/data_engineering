"""notes/15-integrity-encryption.md 의 증거: 무엇이 손상을 잡고 무엇이 조용히 지나가는가, 모듈러 암호화의 바이트, 스트리밍 쓰기, 스레드/메모리 풀."""
import base64
import io
import os
import struct
import subprocess
import sys
import zlib

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pyarrow.parquet.encryption as pe
import pytest

from conftest import elapsed, write
from parquet_bytes import footer, pages

N = 100_000


@pytest.fixture(scope="module")
def t() -> pa.Table:
    rng = np.random.default_rng(0)
    return pa.table({"id": np.arange(N), "v": rng.random(N), "s": [f"s{i}" for i in range(N)]})


def flip(data: bytes, pos: int) -> bytes:
    b = bytearray(data)
    b[pos] ^= 0xFF
    return bytes(b)


def first_page(data: bytes, col: int = 0, rg: int = 0):
    return pages(data, footer(data).meta["row_groups"][rg]["columns"][col]["meta_data"])[0]


def changed(data: bytes, t: pa.Table, **kw) -> int:
    return int((pq.read_table(io.BytesIO(data), **kw)["id"].to_numpy() != t["id"].to_numpy()).sum())


def test_page_checksum_is_opt_in_on_both_sides(t):
    plain = write(t, compression="none", use_dictionary=False, row_group_size=50_000)
    crc = write(t, compression="none", use_dictionary=False, row_group_size=50_000, write_page_checksum=True)
    assert "crc" not in first_page(plain).header and "crc" in first_page(crc).header          # 기본은 안 쓴다
    p = first_page(crc)
    assert zlib.crc32(crc[p.data_offset:p.end]) == p.header["crc"] & 0xFFFFFFFF               # 페이지 본문(압축된 바이트) 의 CRC-32
    bad = flip(crc, p.data_offset + 100)
    with pytest.raises(OSError, match="CRC checksum verification failed for page_ordinal 0"):
        pq.read_table(io.BytesIO(bad), page_checksum_verification=True)
    assert changed(bad, t) == 1                                                                 # 검증을 켜지 않으면 값 하나가 조용히 바뀐 채 읽힌다
    assert changed(flip(plain, first_page(plain).data_offset + 100), t, page_checksum_verification=True) == 1   # 파일에 crc 가 없으면 검증 옵션도 무력


def test_what_corruption_is_and_is_not_caught(t):
    plain = write(t, compression="none", use_dictionary=False, row_group_size=50_000)
    with pytest.raises(pa.ArrowInvalid, match="Parquet magic bytes not found in footer"):
        pq.read_table(io.BytesIO(plain[:-100]))                                                 # 잘린 파일: 끝의 PAR1 이 없다
    z = write(t, compression="zstd", row_group_size=50_000)
    data_page = pages(z, footer(z).meta["row_groups"][0]["columns"][0]["meta_data"])[1]
    with pytest.raises(OSError, match="ZSTD decompression failed: Data corruption detected"):
        pq.read_table(io.BytesIO(flip(z, data_page.data_offset + 50)))                          # zstd 도 구조가 깨질 때만 잡는다 (프레임에 content checksum 은 없다)
    assert changed(flip(z, data_page.data_offset + 500), t) == 5                                # 같은 페이지의 다른 바이트: 값 5 개가 조용히 바뀐다
    s = write(t, compression="snappy", row_group_size=50_000)
    assert changed(flip(s, first_page(s, rg=1).data_offset + 50), t) == 1                       # snappy 는 체크섬이 없어 조용히 틀린 값
    f = footer(plain)
    tail = plain[f.offset:]
    needle = struct.pack("<q", 49_999)                                                          # row group 0 의 id max (max 와 max_value 두 곳)
    assert tail.count(needle) == 2
    bad = bytearray(plain)
    pos = -1
    for _ in range(2):
        pos = tail.find(needle, pos + 1)
        struct.pack_into("<q", bad, f.offset + pos, 40_000)
    bad = bytes(bad)
    assert pq.read_metadata(io.BytesIO(bad)).row_group(0).column(0).statistics.max == 40_000   # footer 엔 체크섬이 없다
    assert pq.read_table(io.BytesIO(bad), filters=[("id", "=", 45_000)]).num_rows == 0         # 틀린 통계 → 틀린 프루닝, 오류 없음
    assert pq.read_table(io.BytesIO(plain), filters=[("id", "=", 45_000)]).num_rows == 1


class XorKms(pe.KmsClient):
    """테스트용 KMS: 마스터 키와 XOR 해서 '감싼다'. 실제론 KMS 서비스 호출 자리."""
    KEYS = {"footer": b"0123456789012345", "col": b"1234567890123456"}

    def __init__(self, keys=None):
        super().__init__()
        self.keys = keys or self.KEYS

    def wrap_key(self, key_bytes, master_key_identifier):
        return base64.b64encode(bytes(a ^ b for a, b in zip(key_bytes, self.keys[master_key_identifier] * 2))).decode()

    def unwrap_key(self, wrapped_key, master_key_identifier):
        return bytes(a ^ b for a, b in zip(base64.b64decode(wrapped_key), self.keys[master_key_identifier] * 2))


def encrypt(t: pa.Table, **cfg) -> bytes:
    factory = pe.CryptoFactory(lambda _: XorKms())
    props = factory.file_encryption_properties(pe.KmsConnectionConfig(), pe.EncryptionConfiguration(footer_key="footer", **cfg))
    buf = io.BytesIO()
    pq.write_table(t, buf, encryption_properties=props, row_group_size=50_000)
    return buf.getvalue()


def decryption(keys=None):
    return pe.CryptoFactory(lambda _: XorKms(keys)).file_decryption_properties(pe.KmsConnectionConfig())


def test_modular_encryption_encrypted_footer(t):
    enc = encrypt(t, column_keys={"col": ["v", "s"]}, encryption_algorithm="AES_GCM_V1", data_key_length_bits=128)
    assert enc[:4] == b"PARE" and enc[-4:] == b"PARE"                                           # 매직이 바뀐다: 키 없는 reader 는 열지도 못한다
    assert len(enc) - len(write(t, row_group_size=50_000)) < 3000                              # GCM nonce+tag 는 페이지당 28 바이트 수준
    with pytest.raises(OSError, match="Could not read encrypted metadata, no decryption found"):
        pq.read_metadata(io.BytesIO(enc))
    assert pq.read_table(io.BytesIO(enc), decryption_properties=decryption()).equals(t)
    m = pq.read_metadata(io.BytesIO(enc), decryption_properties=decryption())
    assert m.row_group(0).column(1).statistics.has_min_max                                     # 키가 있으면 통계·인코딩 전부 보인다
    with pytest.raises(OSError, match="Failed decryption finalization"):
        pq.read_table(io.BytesIO(flip(enc, len(enc) // 2)), decryption_properties=decryption())   # GCM 인증 태그: 변조 감지
    with pytest.raises(OSError, match="Failed decryption finalization"):
        pq.read_table(io.BytesIO(enc), decryption_properties=decryption({**XorKms.KEYS, "footer": b"x" * 16}))   # 틀린 키도 같은 오류


def test_modular_encryption_plaintext_footer(t, tmp_path):
    enc = encrypt(t, column_keys={"col": ["v"]}, plaintext_footer=True)
    assert enc[-4:] == b"PAR1"                                                                  # 평문 footer: 매직 그대로, 키 없이 메타데이터는 읽힌다
    f = footer(enc)
    assert len(f.signature) == 28                                                               # footer 뒤에 nonce 12 + GCM tag 16 서명
    assert list(f.meta["encryption_algorithm"]) == [1] and b'"isFooterKey":true' in f.meta["footer_signing_key_metadata"]   # AES_GCM_V1, 키 재료(JSON) 는 footer 안에
    id_col, v_col = f.meta["row_groups"][0]["columns"][:2]
    assert "crypto_metadata" not in id_col and set(v_col) == {"file_offset", "meta_data", "crypto_metadata", "encrypted_column_metadata"}
    key_material = v_col["crypto_metadata"][2][2]                                              # ENCRYPTION_WITH_COLUMN_KEY{path, key_metadata}
    assert b'"masterKeyID":"col"' in key_material and b'"doubleWrapping":true' in key_material and b'"wrappedDEK"' in key_material
    m = pq.read_metadata(io.BytesIO(enc))
    assert m.num_rows == N and m.row_group(0).column(0).statistics.max == 49_999                # 평문 열의 통계는 보인다
    assert pq.read_table(io.BytesIO(enc), columns=["id"]).num_rows == N                        # 평문 열은 키 없이 읽는다
    with pytest.raises(OSError, match="Cannot decrypt ColumnMetadata"):
        pq.read_table(io.BytesIO(enc), columns=["v"])
    p = tmp_path / "enc.parquet"
    p.write_bytes(enc)
    code = f"import pyarrow.parquet as pq; print(pq.read_metadata('{p}').row_group(0).column(1).statistics)"
    r = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert r.returncode == -6 and "Cannot decrypt ColumnMetadata" in r.stderr                   # 키 없이 암호화 열의 chunk 메타데이터를 만지면 프로세스가 abort 한다 (27.0)
    assert pq.read_table(io.BytesIO(enc), decryption_properties=decryption()).equals(t)


def test_parquet_writer_streams_one_row_group_per_call(t):
    buf = io.BytesIO()
    with pq.ParquetWriter(buf, t.schema, compression="zstd") as w:
        for i in range(10):
            w.write_table(t.slice(i * 10_000, 10_000))
        for b in t.slice(0, 30_000).to_batches(max_chunksize=10_000):
            w.write_batch(b)
    m = pq.read_metadata(io.BytesIO(buf.getvalue()))
    assert (m.num_row_groups, m.num_rows) == (13, 130_000)                                      # 호출 = row group (버퍼링 없음)
    buf = io.BytesIO()
    with pq.ParquetWriter(buf, t.schema) as w:
        for b in t.slice(0, 50_000).to_batches(max_chunksize=1000):
            w.write_batch(b)
    assert pq.read_metadata(io.BytesIO(buf.getvalue())).num_row_groups == 50                    # 작은 배치를 그대로 흘리면 작은 row group 50 개 (03장 함정)
    buf = io.BytesIO()
    with pq.ParquetWriter(buf, t.schema) as w:
        w.write_table(t.slice(0, 10_000), row_group_size=4000)
    assert [pq.read_metadata(io.BytesIO(buf.getvalue())).row_group(i).num_rows for i in range(3)] == [4000, 4000, 2000]
    buf = io.BytesIO()
    w = pq.ParquetWriter(buf, t.schema)
    w.write_table(t.slice(0, 10))
    with pytest.raises(ValueError, match="Table schema does not match schema used to create file"):
        w.write_table(pa.table({"id": [1]}))
    with pytest.raises(pa.ArrowInvalid, match="Parquet magic bytes not found in footer"):
        pq.read_metadata(io.BytesIO(buf.getvalue()))                                            # close 전엔 footer 가 없다: 중단된 쓰기 = 읽을 수 없는 파일
    w.close()
    assert pq.read_metadata(io.BytesIO(buf.getvalue())).num_rows == 10 and w.writer.metadata.num_rows == 10


def test_threads_and_memory_pools():
    rng = np.random.default_rng(0)
    big = pa.table({f"c{i}": rng.random(2_000_000) for i in range(8)})
    data = write(big, compression="zstd", row_group_size=250_000)
    assert pa.cpu_count() >= 2 and pa.io_thread_count() == 8
    single = elapsed(lambda: pq.read_table(io.BytesIO(data), use_threads=False), 2)
    multi = elapsed(lambda: pq.read_table(io.BytesIO(data), use_threads=True), 2)
    assert multi < single                                                                       # 열·row group 단위 병렬 디코딩 (48 코어: 0.07 → 0.01 s)
    assert pa.default_memory_pool().backend_name == "mimalloc" and set(pa.supported_memory_backends()) == {"mimalloc", "jemalloc", "system"}
    pool = pa.proxy_memory_pool(pa.default_memory_pool())
    r = pq.read_table(io.BytesIO(data), memory_pool=pool)
    assert abs(pool.bytes_allocated() - r.nbytes) < 1_000_000 and pool.max_memory() > r.nbytes   # 결과 = 130 MB, 피크는 디코딩 버퍼만큼 더
    read_peak = pool.max_memory()
    del r
    assert pool.bytes_allocated() == 0                                                          # 테이블을 놓으면 풀에 돌아간다 (OS 반환은 allocator 정책)
    pool = pa.proxy_memory_pool(pa.default_memory_pool())
    rows = sum(b.num_rows for b in pq.ParquetFile(io.BytesIO(data), memory_pool=pool).iter_batches(batch_size=100_000))
    assert rows == 2_000_000 and pool.max_memory() < read_peak / 5                              # 스트리밍 피크 23 MB vs 통째 144 MB
    assert "ARROW_DEFAULT_MEMORY_POOL" not in os.environ                                        # 이 env 로 backend 를 바꾼다
