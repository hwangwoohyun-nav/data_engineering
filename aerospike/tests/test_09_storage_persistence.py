"""notes/09-storage-persistence.md 의 증거: device(file) vs memory 엔진, 8MiB write block·flush·partial_writes, 16B 정렬 레코드·64B 인덱스 엔트리,
디스크에 평문·삭제해도 안 지워짐, defrag(lwm 50%, post-write-cache 안 블록은 제외), cold start(CE 는 항상): 삭제/truncate 된 레코드 부활, 만료는 안 부활,
mem 데이터 소실, set-config 소실, sindex/UDF 는 SMD 로 유지, durable delete 는 25 EnterpriseOnly."""
import subprocess
import time

import aerospike
import pytest
from aerospike import exception as ex

from conftest import CONTAINER, MEM_NS, NS, docker, info, ns_stats, set_stats, sindex_list, unique, wait_for

WBLOCK = 8 * 1024 * 1024


def file_stats(client):
    st = ns_stats(client)
    return {k.split(".")[-1]: int(v) for k, v in st.items()
            if k.startswith("storage-engine.file[0].") and k.split(".")[-1] in ("used_bytes", "free_wblocks", "write_q", "writes", "partial_writes", "defrag_q", "defrag_reads", "defrag_writes")}


def grep_count(marker: str) -> int:
    return int(docker("exec", CONTAINER, "grep", "-a", "-c", marker, "/opt/aerospike/data/test.dat", check=False).strip() or 0)


def test_engines_and_layout(client, setname):
    s = setname("09")
    conf = dict(x.split("=", 1) for x in info(client, "get-config:context=namespace;id=test").split(";"))
    mconf = dict(x.split("=", 1) for x in info(client, "get-config:context=namespace;id=mem").split(";"))
    assert conf["storage-engine"] == "device" and conf["storage-engine.file[0]"] == "/opt/aerospike/data/test.dat" and conf["storage-engine.filesize"] == str(2 * 1024**3)
    assert conf["index-type"] == "mem" and conf["sindex-type"] == "mem"                             # CE 는 인덱스가 메모리뿐 (flash/pmem 은 EE)
    assert conf["storage-engine.commit-to-device"] == "false" and conf["storage-engine.flush-max-ms"] == "1000" and conf["storage-engine.post-write-cache"] == str(256 * 1024**2)
    assert mconf["storage-engine"] == "memory" and mconf["storage-engine.data-size"] == str(512 * 1024**2) and "storage-engine.stripe[0]" in mconf   # memory 엔진도 스트라이프(= 가상 디바이스) 로 쪼갠다
    assert "write-block-size" not in "".join(conf)                                                       # 7.1+ 고정 8MiB
    st = ns_stats(client)
    fs = file_stats(client)
    assert int(st["data_total_bytes"]) == 2 * 1024**3
    assert fs["free_wblocks"] <= 2 * 1024**3 // WBLOCK - 1                                               # 256 블록 중 하나는 쓰는 중
    # 파일은 sparse: ls/stat 은 2GiB, 실제 할당(du) 은 한 번이라도 쓴 블록만 (갓 만든 파일은 수십 MB, 오래 쓴 서버는 truncate 된 블록도 남아 커진다)
    apparent = int(docker("exec", CONTAINER, "stat", "-c", "%s", "/opt/aerospike/data/test.dat"))
    du = int(docker("exec", CONTAINER, "du", "-k", "/opt/aerospike/data/test.dat").split()[0]) * 1024
    assert apparent == 2 * 1024**3 and int(st["data_used_bytes"]) <= du <= apparent
    # 인덱스 엔트리는 레코드당 64B, 레코드는 16B 정렬
    assert int(st["index_used_bytes"]) == 64 * int(st["objects"])
    client.put((NS, s, "r1"), {"a": 1})
    b1 = int(set_stats(client, NS, s)["data_used_bytes"])
    client.put((NS, s, "r2"), {"a": "x" * 100})
    b2 = int(set_stats(client, NS, s)["data_used_bytes"])
    assert b1 == 64 and (b2 - b1) == 176 and b1 % 16 == 0 and b2 % 16 == 0


def test_writes_land_in_blocks_and_deletes_do_not_erase(client, setname):
    s = setname("09")
    marker = "ZQXMARKER" + unique("m")
    before = file_stats(client)
    client.put((NS, s, "mk"), {"m": marker})
    wait_for(lambda: file_stats(client)["partial_writes"] > before["partial_writes"], timeout=5, what="flush")   # flush-max-ms 1000: 덜 찬 블록도 1초 안에 flush
    assert grep_count(marker) == 1                                                                      # 압축/암호화 없는 CE 는 평문 그대로
    client.remove((NS, s, "mk"))
    time.sleep(1.5)
    assert grep_count(marker) == 1                                                                      # 삭제는 인덱스 엔트리만 지운다. 데이터는 defrag/덮어쓰기 전까지 남는다
    with pytest.raises(ex.RecordNotFound):
        client.get((NS, s, "mk"))
    # durable delete(tombstone) 는 EE 전용
    client.put((NS, s, "dd"), {"a": 1})
    with pytest.raises(ex.AerospikeError) as e:
        client.remove((NS, s, "dd"), policy={"durable_delete": True})
    assert e.value.code == 25 and "ENTERPRISE_ONLY" in e.value.msg


def test_defrag_needs_blocks_out_of_post_write_cache(client, setname):
    s = setname("09")
    blob = bytearray(b"y" * 100_000)

    def fill_and_delete():
        a = file_stats(client)
        for i in range(300):
            client.put((NS, s, i), {"b": blob, "i": i})                                                   # 30MB ≈ 4 블록
        wait_for(lambda: file_stats(client)["writes"] >= a["writes"] + 3, timeout=5, what="full block writes")
        a = file_stats(client)
        for i in range(300):
            if i % 5:
                client.remove((NS, s, i))                                                                 # 80% 삭제 → 블록 사용률 20% < defrag-lwm-pct 50
        return a

    a = fill_and_delete()
    time.sleep(8)
    x = file_stats(client)
    assert x["defrag_reads"] == a["defrag_reads"] and x["free_wblocks"] == a["free_wblocks"]              # post-write-cache(256MB) 안의 블록은 defrag 대상이 아니다
    client.truncate(NS, s, 0)
    assert info(client, "set-config:context=namespace;id=test;post-write-cache=0") == "ok"
    try:
        a = fill_and_delete()
        wait_for(lambda: file_stats(client)["defrag_reads"] > a["defrag_reads"] and file_stats(client)["free_wblocks"] >= a["free_wblocks"] + 2,
                 timeout=30, what="defrag")                                                                # 살아 있는 20% 를 새 블록에 모아 쓰고(defrag_writes) 옛 블록은 free 큐로
        assert all(client.get((NS, s, i))[2]["i"] == i for i in range(0, 300, 5))
    finally:
        assert info(client, f"set-config:context=namespace;id=test;post-write-cache={256 * 1024**2}") == "ok"


def test_cold_start_resurrects_non_durable_deletes(client, setname, sindex):
    """CE 는 항상 cold start: 디바이스를 읽어 인덱스를 다시 만든다. 그래서 삭제/truncate 된 레코드가 되살아나고(좀비), 만료된 것만 걸러진다."""
    s, s_tr = setname("09"), setname("09tr")
    client.put((NS, s, "keep"), {"a": 1})
    client.put((NS, s, "zombie"), {"z": 1})
    client.put((NS, s, "ttl"), {"e": 1}, policy={"ttl": 2})
    client.put((MEM_NS, s, "m"), {"m": 1})
    client.put((NS, s_tr, "a"), {"a": 1})
    sindex(s, "a", aerospike.INDEX_INTEGER, "a")
    time.sleep(1.5)                                                                                      # flush 뒤에 지워야 디스크에 남은 복사본이 있다
    client.remove((NS, s, "zombie"))
    client.truncate(NS, s_tr, 0)
    assert info(client, f"set-config:context=namespace;id=test;set={s};default-ttl=7") == "ok"
    wait_for(lambda: client.exists((NS, s_tr, "a"))[1] is None and client.exists((NS, s, "zombie"))[1] is None, timeout=10, what="deleted")
    time.sleep(1.5)
    objects_before = int(ns_stats(client)["objects"])
    docker("restart", CONTAINER)

    def up():
        try:
            return docker("exec", CONTAINER, "asinfo", "-v", "status", check=False, timeout=5).strip() == "ok" and client.info_random_node("status").strip().endswith("ok")
        except Exception:
            return False
    wait_for(up, timeout=120, what="restart")
    def logs_since():                                                                                       # asd 로그는 stderr 로 나온다
        return subprocess.run(["docker", "logs", "--since", "3m", CONTAINER], capture_output=True, text=True).stderr
    logs = wait_for(lambda: (lambda l: l if "{test} beginning cold start" in l else None)(logs_since()), timeout=30, what="cold start log")
    assert "reading device to load index" in logs                                                         # CE 엔 fast restart 가 없다
    assert client.get((NS, s, "keep"))[2] == {"a": 1}                                                    # device 네임스페이스는 유지
    assert client.exists((NS, s, "zombie"))[1] is not None                                               # 좀비: 비내구 삭제는 cold start 에 되살아난다
    assert client.exists((NS, s_tr, "a"))[1] is not None                                                 # CE 의 truncate 도 마찬가지
    assert client.exists((NS, s, "ttl"))[1] is None                                                      # 만료(void-time 지남) 는 cold start 가 걸러낸다
    assert client.exists((MEM_NS, s, "m"))[1] is None and ns_stats(client, MEM_NS)["objects"] == "0"   # memory 엔진은 재시작에 비어 있다
    assert int(ns_stats(client)["objects"]) >= objects_before                                            # 이전 모듈들이 지운 것까지 돌아와 오히려 늘어난다
    assert set_stats(client, NS, s)["default-ttl"] == "0"                                                # set-config 로 바꾼 셋 설정은 날아간다 (설정 파일만 영구)
    assert f"{s}_a" in sindex_list(client)                                                               # sindex 정의는 SMD(/opt/aerospike/smd/sindex.smd) 에 있어 유지된다
    assert "sindex.smd" in docker("exec", CONTAINER, "ls", "/opt/aerospike/smd")
