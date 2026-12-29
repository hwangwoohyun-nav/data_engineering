"""notes/08-httpfs-s3.md 의 증거. HTTP Range 요청 순서(footer → 열 chunk), 외부 파일 캐시(ETag 검증), HTTP 로깅, S3(moto) secret/COPY/glob/파티션, 캐시 무효화."""
from __future__ import annotations

import email.utils
import functools
import http.server
import io
import os
import socket
import socketserver
import subprocess
import sys
import threading
import time
from pathlib import Path

import boto3
import duckdb
import pytest

from conftest import one, q

N = 1_000_000


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class RangeHandler(http.server.SimpleHTTPRequestHandler):
    """Range 와 ETag 를 지원하는 정적 서버. 모든 요청을 server.log 에 (method, Range) 로 남긴다."""
    def log_message(self, *a):
        pass

    def do_GET(self):
        self.server.log.append((self.command, self.headers.get("Range")))
        return super().do_GET()

    def do_HEAD(self):
        self.server.log.append((self.command, None))
        return super().do_HEAD()

    def end_headers(self):
        path = self.translate_path(self.path)
        if os.path.exists(path):
            st = os.stat(path)
            self.send_header("ETag", f'"{int(st.st_mtime)}-{st.st_size}"')
            self.send_header("Accept-Ranges", "bytes")
        super().end_headers()

    def send_head(self):
        rng = self.headers.get("Range")
        path = self.translate_path(self.path)
        if rng and os.path.exists(path):
            st = os.stat(path)
            start, end = rng.replace("bytes=", "").split("-")
            start, end = int(start), (int(end) if end else st.st_size - 1)
            with open(path, "rb") as f:
                f.seek(start)
                data = f.read(end - start + 1)
            self.send_response(206)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Content-Range", f"bytes {start}-{end}/{st.st_size}")
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Last-Modified", email.utils.formatdate(st.st_mtime, usegmt=True))
            self.end_headers()
            return io.BytesIO(data)
        return super().send_head()


@pytest.fixture(scope="module")
def data_dir(tmp_path_factory) -> Path:
    d = tmp_path_factory.mktemp("http")
    duckdb.connect().execute(f"copy (select i, (random() * 1e6)::bigint as r, md5(i::varchar) as s from range({N}) r(i)) to '{d}/p.parquet' (format parquet, row_group_size 100000)")
    return d


@pytest.fixture
def http(data_dir):
    """(url, log) — 테스트마다 새 서버라 요청 로그가 깨끗하다."""
    port = free_port()
    srv = socketserver.ThreadingTCPServer(("127.0.0.1", port), functools.partial(RangeHandler, directory=str(data_dir)))
    srv.daemon_threads = True
    srv.log = []
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{port}/p.parquet", srv.log
    srv.shutdown()


@pytest.fixture(scope="module")
def moto():
    """moto 의 S3 mock 서버 (프로세스). (endpoint host:port, boto3 client)"""
    port = free_port()
    proc = subprocess.Popen([sys.executable, "-m", "moto.server", "-p", str(port), "-H", "127.0.0.1"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(100):
        try:
            socket.create_connection(("127.0.0.1", port), 0.2).close()
            break
        except OSError:
            time.sleep(0.1)
    s3 = boto3.client("s3", endpoint_url=f"http://127.0.0.1:{port}", aws_access_key_id="testing", aws_secret_access_key="testing", region_name="us-east-1")
    s3.create_bucket(Bucket="learn")
    yield f"127.0.0.1:{port}", s3
    proc.terminate()
    proc.wait()


@pytest.fixture
def hcon(con):
    con.execute("install httpfs; load httpfs")
    return con


def http_log(con) -> list[tuple]:
    return q(con, "select request.type, request.headers['Range'], response.status from duckdb_logs_parsed('HTTP') order by timestamp")


def test_http_reads_footer_then_only_needed_column_chunks(hcon, http):
    """원격 parquet: HEAD(크기) → 파일 끝 Range(footer) → 필요한 열 chunk 만 Range 로. 열 하나는 row group 당 요청 1 개, 필터가 row group 을 거르면 chunk 요청도 준다."""
    url, log = http
    def span(r: str) -> tuple[int, int]:
        a, b = r.split("=")[1].split("-")
        return int(a), int(b)
    assert one(hcon, f"select sum(i) from read_parquet('{url}')") == N * (N - 1) // 2
    methods = [m for m, _ in log]
    assert methods[0] == "HEAD" and 11 <= methods.count("GET") <= 13               # footer 1~2 + 열 chunk 10 (스레드 경쟁으로 footer 가 두 번 올 때가 있다)
    assert span(log[1][1])[1] >= 41_000_000                                        # 첫 GET 은 파일 끝(footer)
    chunk_sizes = [b - a + 1 for _, r in log[1:] if r for a, b in [span(r)] if b < 41_000_000]
    assert len(chunk_sizes) == 10 and all(380_000 < s < 420_000 for s in chunk_sizes)      # i 열 chunk ≈ 405 KB × 10 row group

    log.clear()
    hcon.execute("set enable_external_file_cache = false")
    assert one(hcon, f"select count(*) from read_parquet('{url}') where i between 250000 and 250100") == 101
    assert 2 <= [m for m, _ in log].count("GET") <= 3                             # footer + chunk 1 (row group 프루닝)
    log.clear()
    assert one(hcon, f"select count(*) from read_parquet('{url}') where s like 'ab%'") > 0
    sizes = [int(r.split("-")[1]) - int(r.split("=")[1].split("-")[0]) + 1 for _, r in log[3:]]
    assert len(sizes) >= 10 and max(sizes) > 1_000_000                            # md5 열 chunk 는 수 MB


def test_external_file_cache_revalidates_with_head(hcon, http):
    """두 번째 읽기는 HEAD 한 번(ETag/크기 검증) 으로 끝난다. duckdb_external_file_cache() 에 읽어 둔 범위가 보이고, 끄면 다시 다 받는다."""
    url, log = http
    one(hcon, f"select sum(i) from read_parquet('{url}')")
    first = len(log)
    log.clear()
    one(hcon, f"select sum(i) from read_parquet('{url}')")
    assert log == [("HEAD", None)]
    n, nbytes, loaded = q(hcon, "select count(*), sum(nr_bytes), bool_and(loaded) from duckdb_external_file_cache()")[0]
    assert n == 11 and 4_000_000 < nbytes < 4_300_000 and loaded                    # footer + i 열 chunk 10 개
    assert one(hcon, "select current_setting('enable_external_file_cache')") is True
    hcon.execute("set enable_external_file_cache = false")
    log.clear()
    one(hcon, f"select sum(i) from read_parquet('{url}')")
    assert len(log) == first


def test_http_logging(hcon, http):
    """2.0: CALL enable_logging('HTTP') → duckdb_logs_parsed('HTTP') 의 request/response struct. 옛 enable_http_logging 설정은 없다."""
    url, _ = http
    with pytest.raises(duckdb.CatalogException, match="unrecognized configuration parameter"):
        hcon.execute("set enable_http_logging = true")
    hcon.execute("call enable_logging('HTTP')")
    one(hcon, f"select count(*) from read_parquet('{url}') where i < 10")
    rows = http_log(hcon)
    assert rows[0] == ("HEAD", None, "OK_200")
    assert rows[1][0] == "GET" and rows[1][2] == "PartialContent_206"
    assert q(hcon, "select distinct type from duckdb_logs()") == [("HTTP",)]
    hcon.execute("call truncate_duckdb_logs()")
    assert one(hcon, "select count(*) from duckdb_logs()") == 0
    hcon.execute("call disable_logging()")
    assert dict(q(hcon, "select name, value from duckdb_settings() where name in ('async_threads', 'http_retries', 'http_keep_alive', 'httpfs_client_implementation')")) == {
        "async_threads": str(4 * os.cpu_count()), "http_keep_alive": "true", "http_retries": "3", "httpfs_client_implementation": "default"}


def test_s3_needs_secret_and_url_parameters_are_disabled(hcon, moto):
    endpoint, _ = moto
    with pytest.raises(duckdb.HTTPException, match="HTTP 403"):
        hcon.execute("select count(*) from read_parquet('s3://learn/x.parquet')").fetchall()
    with pytest.raises(duckdb.HTTPException, match="HTTP 403"):               # 2.0: ?s3_access_key_id= 는 무시된다
        hcon.execute("select count(*) from read_parquet('s3://learn/x.parquet?s3_access_key_id=testing&s3_secret_access_key=testing')").fetchall()
    assert one(hcon, "select current_setting('s3_enable_deprecated_url_parameters')") in (None, False)
    hcon.execute(f"create secret s3m (type s3, key_id 'testing', secret 'testing', region 'us-east-1', endpoint '{endpoint}', url_style 'path', use_ssl false)")
    assert q(hcon, "select name, type, provider, persistent, scope from duckdb_secrets()") == [("s3m", "s3", "config", False, ["s3://", "s3n://", "s3a://"])]
    assert q(hcon, "select name, persistent from which_secret('s3://learn/x', 's3')") == [("s3m", "TEMPORARY")]
    with pytest.raises(duckdb.HTTPException, match="HTTP 404"):               # 인증은 됐고 객체가 없다
        hcon.execute("select count(*) from read_parquet('s3://learn/x.parquet')").fetchall()


def test_s3_copy_glob_partition_and_range_reads(hcon, moto, data_dir):
    endpoint, s3 = moto
    hcon.execute(f"create secret s3m (type s3, key_id 'testing', secret 'testing', region 'us-east-1', endpoint '{endpoint}', url_style 'path', use_ssl false)")
    hcon.execute(f"copy (select * from read_parquet('{data_dir}/p.parquet')) to 's3://learn/data/p.parquet' (format parquet)")
    hcon.execute("copy (select i, 'c' || (i % 2) as k from range(100) r(i)) to 's3://learn/part' (format parquet, partition_by (k))")
    keys = sorted(o["Key"] for o in s3.list_objects_v2(Bucket="learn")["Contents"])
    assert keys == ["data/p.parquet", "part/k=c0/data_0.parquet", "part/k=c1/data_0.parquet"]
    assert q(hcon, "select file from glob('s3://learn/part/**') order by 1") == [("s3://learn/part/k=c0/data_0.parquet",), ("s3://learn/part/k=c1/data_0.parquet",)]
    assert one(hcon, "select count(*) from read_parquet('s3://learn/part/**/*.parquet') where k = 'c1'") == 50

    hcon.execute("call enable_logging('HTTP')")
    assert one(hcon, "select count(*) from read_parquet('s3://learn/data/p.parquet') where i between 250000 and 250100") == 101
    rows = http_log(hcon)
    assert [r[0] for r in rows] == ["HEAD", "GET", "GET"]                         # 크기 → footer → chunk 하나
    assert rows[1][1].startswith("bytes=41") and rows[2][2] == "PartialContent_206"

    hcon.execute("call truncate_duckdb_logs()")
    one(hcon, "select sum(i) from read_parquet('s3://learn/data/p.parquet')")
    hcon.execute("call truncate_duckdb_logs()")
    one(hcon, "select sum(i) from read_parquet('s3://learn/data/p.parquet')")
    assert [r[0] for r in http_log(hcon)] == ["HEAD"]                              # 캐시: ETag 검증만
    hcon.execute("call truncate_duckdb_logs()")
    hcon.execute(f"copy (select * from read_parquet('{data_dir}/p.parquet') limit 10) to 's3://learn/data/p.parquet' (format parquet)")
    assert one(hcon, "select count(*) from read_parquet('s3://learn/data/p.parquet')") == 10
    assert [r[0] for r in http_log(hcon)] == ["PUT", "HEAD", "GET"]               # 덮어쓰기(PUT) 뒤 HEAD 의 ETag 가 달라져 다시 받는다 (작은 파일은 GET 하나)
