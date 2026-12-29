"""Parquet 파일을 pyarrow 없이 바이트로 읽는 헬퍼.

footer(Thrift compact protocol 로 직렬화된 FileMetaData), 페이지 헤더, bloom filter 를 직접 디코딩해서
pyarrow 가 보고하는 메타데이터가 실제 바이트와 같은지 확인하는 데 쓴다.
Thrift IDL: https://github.com/apache/parquet-format/blob/master/src/main/thrift/parquet.thrift
"""
from __future__ import annotations

import struct
from dataclasses import dataclass

MAGIC = b"PAR1"
MAGIC_ENCRYPTED = b"PARE"

# ---- parquet.thrift 의 enum 들 ----
TYPE = {0: "BOOLEAN", 1: "INT32", 2: "INT64", 3: "INT96", 4: "FLOAT", 5: "DOUBLE", 6: "BYTE_ARRAY", 7: "FIXED_LEN_BYTE_ARRAY"}
ENCODING = {0: "PLAIN", 2: "PLAIN_DICTIONARY", 3: "RLE", 4: "BIT_PACKED", 5: "DELTA_BINARY_PACKED",
            6: "DELTA_LENGTH_BYTE_ARRAY", 7: "DELTA_BYTE_ARRAY", 8: "RLE_DICTIONARY", 9: "BYTE_STREAM_SPLIT"}
CODEC = {0: "UNCOMPRESSED", 1: "SNAPPY", 2: "GZIP", 3: "LZO", 4: "BROTLI", 5: "LZ4", 6: "ZSTD", 7: "LZ4_RAW"}
PAGE_TYPE = {0: "DATA_PAGE", 1: "INDEX_PAGE", 2: "DICTIONARY_PAGE", 3: "DATA_PAGE_V2"}
REPETITION = {0: "REQUIRED", 1: "OPTIONAL", 2: "REPEATED"}
BOUNDARY_ORDER = {0: "UNORDERED", 1: "ASCENDING", 2: "DESCENDING"}

# ---- 구조체 필드 id → 이름 (parquet.thrift 순서 그대로) ----
FILE_META = {1: "version", 2: "schema", 3: "num_rows", 4: "row_groups", 5: "key_value_metadata", 6: "created_by",
             7: "column_orders", 8: "encryption_algorithm", 9: "footer_signing_key_metadata"}
SCHEMA_ELEMENT = {1: "type", 2: "type_length", 3: "repetition_type", 4: "name", 5: "num_children", 6: "converted_type",
                  7: "scale", 8: "precision", 9: "field_id", 10: "logicalType"}
ROW_GROUP = {1: "columns", 2: "total_byte_size", 3: "num_rows", 4: "sorting_columns", 5: "file_offset",
             6: "total_compressed_size", 7: "ordinal"}
COLUMN_CHUNK = {1: "file_path", 2: "file_offset", 3: "meta_data", 4: "offset_index_offset", 5: "offset_index_length",
                6: "column_index_offset", 7: "column_index_length", 8: "crypto_metadata", 9: "encrypted_column_metadata"}
COLUMN_META = {1: "type", 2: "encodings", 3: "path_in_schema", 4: "codec", 5: "num_values", 6: "total_uncompressed_size",
               7: "total_compressed_size", 8: "key_value_metadata", 9: "data_page_offset", 10: "index_page_offset",
               11: "dictionary_page_offset", 12: "statistics", 13: "encoding_stats", 14: "bloom_filter_offset",
               15: "bloom_filter_length", 16: "size_statistics", 17: "geospatial_statistics"}
STATISTICS = {1: "max", 2: "min", 3: "null_count", 4: "distinct_count", 5: "max_value", 6: "min_value",
              7: "is_max_value_exact", 8: "is_min_value_exact"}
PAGE_ENCODING_STATS = {1: "page_type", 2: "encoding", 3: "count"}
PAGE_HEADER = {1: "type", 2: "uncompressed_page_size", 3: "compressed_page_size", 4: "crc", 5: "data_page_header",
               6: "index_page_header", 7: "dictionary_page_header", 8: "data_page_header_v2"}
DATA_PAGE_HEADER = {1: "num_values", 2: "encoding", 3: "definition_level_encoding", 4: "repetition_level_encoding", 5: "statistics"}
DATA_PAGE_HEADER_V2 = {1: "num_values", 2: "num_nulls", 3: "num_rows", 4: "encoding", 5: "definition_levels_byte_length",
                       6: "repetition_levels_byte_length", 7: "is_compressed", 8: "statistics"}
DICTIONARY_PAGE_HEADER = {1: "num_values", 2: "encoding", 3: "is_sorted"}
COLUMN_INDEX = {1: "null_pages", 2: "min_values", 3: "max_values", 4: "boundary_order", 5: "null_counts",
                6: "repetition_level_histograms", 7: "definition_level_histograms"}
OFFSET_INDEX = {1: "page_locations", 2: "unencoded_byte_array_data_bytes"}
PAGE_LOCATION = {1: "offset", 2: "compressed_page_size", 3: "first_row_index"}
BLOOM_FILTER_HEADER = {1: "numBytes", 2: "algorithm", 3: "hash", 4: "compression"}
KEY_VALUE = {1: "key", 2: "value"}
SORTING_COLUMN = {1: "column_idx", 2: "descending", 3: "nulls_first"}
SIZE_STATISTICS = {1: "unencoded_byte_array_data_bytes", 2: "repetition_level_histogram", 3: "definition_level_histogram"}


# ---- Thrift compact protocol 디코더 (IDL 없이 필드 id → 값 트리로 푼다) ----
class Compact:
    """https://github.com/apache/thrift/blob/master/doc/specs/thrift-compact-protocol.md"""

    STOP, TRUE, FALSE, BYTE, I16, I32, I64, DOUBLE, BINARY, LIST, SET, MAP, STRUCT = range(13)

    def __init__(self, data: bytes, pos: int = 0):
        self.data = data
        self.pos = pos

    def varint(self) -> int:
        result, shift = 0, 0
        while True:
            b = self.data[self.pos]
            self.pos += 1
            result |= (b & 0x7F) << shift
            if not b & 0x80:
                return result
            shift += 7

    def zigzag(self) -> int:
        n = self.varint()
        return (n >> 1) ^ -(n & 1)

    def value(self, ftype: int):
        if ftype == self.TRUE:
            return True
        if ftype == self.FALSE:
            return False
        if ftype == self.BYTE:
            v = self.data[self.pos]
            self.pos += 1
            return v - 256 if v > 127 else v
        if ftype in (self.I16, self.I32, self.I64):
            return self.zigzag()
        if ftype == self.DOUBLE:
            v = struct.unpack_from("<d", self.data, self.pos)[0]
            self.pos += 8
            return v
        if ftype == self.BINARY:
            n = self.varint()
            v = self.data[self.pos:self.pos + n]
            self.pos += n
            return v
        if ftype in (self.LIST, self.SET):
            head = self.data[self.pos]
            self.pos += 1
            size, etype = head >> 4, head & 0x0F
            if size == 15:
                size = self.varint()
            if etype in (self.TRUE, self.FALSE):   # 컬렉션 안의 bool 은 1 바이트(1=true, 2=false)
                out = []
                for _ in range(size):
                    out.append(self.data[self.pos] == 1)
                    self.pos += 1
                return out
            return [self.value(etype) for _ in range(size)]
        if ftype == self.MAP:
            size = self.varint()
            if size == 0:
                return {}
            head = self.data[self.pos]
            self.pos += 1
            ktype, vtype = head >> 4, head & 0x0F
            return {self.value(ktype): self.value(vtype) for _ in range(size)}
        if ftype == self.STRUCT:
            return self.struct()
        raise ValueError(f"unknown thrift type {ftype} at {self.pos}")

    def struct(self) -> dict[int, object]:
        fields: dict[int, object] = {}
        last_id = 0
        while True:
            head = self.data[self.pos]
            self.pos += 1
            ftype = head & 0x0F
            if ftype == self.STOP:
                return fields
            delta = head >> 4
            if delta:
                fid = last_id + delta
            else:
                fid = self.zigzag()   # i16 zigzag
            fields[fid] = self.value(ftype)
            last_id = fid


def decode(data: bytes, pos: int = 0) -> tuple[dict[int, object], int]:
    """pos 에서 Thrift 구조체 하나를 디코딩해 (필드 트리, 끝 위치) 를 돌려준다."""
    c = Compact(data, pos)
    return c.struct(), c.pos


def named(fields: dict[int, object], names: dict[int, str], nested: dict[str, dict] | None = None) -> dict[str, object]:
    """필드 id 트리를 이름 트리로 바꾼다. nested 로 하위 구조체의 이름표를 준다."""
    out = {}
    for fid, v in fields.items():
        name = names.get(fid, f"field_{fid}")
        sub = (nested or {}).get(name)
        if sub is not None:
            if isinstance(v, list):
                v = [named(x, sub) if isinstance(x, dict) else x for x in v]
            elif isinstance(v, dict):
                v = named(v, sub)
        out[name] = v
    return out


# ---- 파일 레벨 ----
@dataclass
class Footer:
    raw: dict[int, object]          # 필드 id 트리
    meta: dict[str, object]         # 이름 트리
    length: int                     # footer 바이트 길이 (FileMetaData 직렬화 크기 + 서명)
    offset: int                     # footer 시작 오프셋
    signature: bytes = b""          # plaintext footer 암호화 모드의 꼬리 서명 (nonce 12 + GCM tag 16)


def footer(data: bytes) -> Footer:
    """파일 끝의 [FileMetaData][4 byte 길이]["PAR1"] 을 읽는다."""
    assert data[:4] == MAGIC and data[-4:] == MAGIC, (data[:4], data[-4:])
    length = struct.unpack_from("<i", data, len(data) - 8)[0]
    start = len(data) - 8 - length
    raw, end = decode(data, start)
    signature = data[end:len(data) - 8]
    assert len(signature) in (0, 28), (end, len(data) - 8)
    meta = named(raw, FILE_META, {
        "schema": SCHEMA_ELEMENT,
        "key_value_metadata": KEY_VALUE,
        "row_groups": ROW_GROUP,
    })
    for rg in meta.get("row_groups", []):
        rg["columns"] = [named(c, COLUMN_CHUNK, {"meta_data": COLUMN_META}) for c in rg["columns"]]
        rg["sorting_columns"] = [named(s, SORTING_COLUMN) for s in rg.get("sorting_columns", [])]
        for c in rg["columns"]:
            md = c.get("meta_data")
            if md:
                md["encodings"] = [ENCODING[e] for e in md["encodings"]]
                md["type"] = TYPE[md["type"]]
                md["codec"] = CODEC[md["codec"]]
                md["path_in_schema"] = [p.decode() for p in md["path_in_schema"]]
                if "statistics" in md:
                    md["statistics"] = named(md["statistics"], STATISTICS)
                if "encoding_stats" in md:
                    md["encoding_stats"] = [
                        {"page_type": PAGE_TYPE[s[1]], "encoding": ENCODING[s[2]], "count": s[3]} for s in md["encoding_stats"]]
                if "size_statistics" in md:
                    md["size_statistics"] = named(md["size_statistics"], SIZE_STATISTICS)
    for el in meta.get("schema", []):
        el["name"] = el["name"].decode()
        if "type" in el:
            el["type"] = TYPE[el["type"]]
        if "repetition_type" in el:
            el["repetition_type"] = REPETITION[el["repetition_type"]]
    return Footer(raw, meta, length, start, signature)


@dataclass
class Page:
    offset: int                 # 페이지 헤더 시작
    header_size: int
    type: str
    uncompressed_size: int
    compressed_size: int
    header: dict[str, object]   # 이름 트리 (data_page_header / dictionary_page_header / data_page_header_v2 포함)

    @property
    def num_values(self) -> int:
        for k in ("data_page_header", "data_page_header_v2", "dictionary_page_header"):
            if k in self.header:
                return self.header[k]["num_values"]
        return 0

    @property
    def data_offset(self) -> int:
        return self.offset + self.header_size

    @property
    def end(self) -> int:
        return self.data_offset + self.compressed_size


def pages(data: bytes, column_meta: dict[str, object]) -> list[Page]:
    """column chunk 의 첫 페이지(dictionary 가 있으면 그것) 부터 페이지 헤더를 차례로 걷는다.

    num_values 는 data page 의 값 수 합이 ColumnMetaData.num_values 가 될 때까지 (dictionary page 는 세지 않는다).
    """
    start = column_meta.get("dictionary_page_offset", column_meta["data_page_offset"])
    pos, seen, out = start, 0, []
    while seen < column_meta["num_values"]:
        raw, end = decode(data, pos)
        h = named(raw, PAGE_HEADER, {
            "data_page_header": DATA_PAGE_HEADER,
            "data_page_header_v2": DATA_PAGE_HEADER_V2,
            "dictionary_page_header": DICTIONARY_PAGE_HEADER,
        })
        for k in ("data_page_header", "data_page_header_v2", "dictionary_page_header"):
            if k in h:
                h[k]["encoding"] = ENCODING[h[k]["encoding"]]
                if "statistics" in h[k]:
                    h[k]["statistics"] = named(h[k]["statistics"], STATISTICS)
        page = Page(pos, end - pos, PAGE_TYPE[h["type"]], h["uncompressed_page_size"], h["compressed_page_size"], h)
        out.append(page)
        if page.type != "DICTIONARY_PAGE":
            seen += page.num_values
        pos = page.end
    return out


def column_index(data: bytes, chunk: dict[str, object]) -> dict[str, object]:
    raw, _ = decode(data, chunk["column_index_offset"])
    ci = named(raw, COLUMN_INDEX)
    ci["boundary_order"] = BOUNDARY_ORDER[ci["boundary_order"]]
    return ci


def offset_index(data: bytes, chunk: dict[str, object]) -> dict[str, object]:
    raw, _ = decode(data, chunk["offset_index_offset"])
    oi = named(raw, OFFSET_INDEX)
    oi["page_locations"] = [named(p, PAGE_LOCATION) for p in oi["page_locations"]]
    return oi


def bloom_filter(data: bytes, column_meta: dict[str, object]) -> tuple[dict[str, object], bytes]:
    """(BloomFilterHeader, 비트셋 바이트)."""
    raw, end = decode(data, column_meta["bloom_filter_offset"])
    h = named(raw, BLOOM_FILTER_HEADER)
    bits = data[end:end + h["numBytes"]]
    return h, bits


def leaf_columns(meta: dict[str, object]) -> list[str]:
    """schema 요소 중 자식이 없는(leaf) 것의 이름. 중첩이면 경로가 아니라 leaf 이름만."""
    return [el["name"] for el in meta["schema"][1:] if not el.get("num_children")]


def rle_hybrid(data: bytes, bit_width: int, count: int, pos: int = 0) -> list[int]:
    """RLE/bit-packed 하이브리드 (레벨, dictionary 인덱스) 를 count 개 푼다."""
    out: list[int] = []
    c = Compact(data, pos)
    while len(out) < count:
        header = c.varint()
        if header & 1:                                   # bit-packed: (그룹 수 << 1) | 1, 그룹 = 8 값
            groups = header >> 1
            nbytes = groups * bit_width
            chunk = int.from_bytes(data[c.pos:c.pos + nbytes], "little")
            c.pos += nbytes
            mask = (1 << bit_width) - 1
            for i in range(groups * 8):
                out.append((chunk >> (i * bit_width)) & mask)
        else:                                            # RLE: (반복 수 << 1), 값은 bit_width 를 바이트로 올린 크기
            n = header >> 1
            width = (bit_width + 7) // 8
            v = int.from_bytes(data[c.pos:c.pos + width], "little")
            c.pos += width
            out += [v] * n
    return out[:count]
