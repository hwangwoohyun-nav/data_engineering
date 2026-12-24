"""notes/10-streaming.md 의 증거: stdin/stdout 프로토콜, 리듀서는 정렬된 줄을 연속으로 받음, -files 배포, combiner, map-only, 실패 재시도."""
import collections
import pathlib

import pytest

from conftest import NN_CONTAINER, STREAMING_JAR, app_id_from_output, docker_exec, hadoop, hdfs_dfs, hs_get, rm_app, wait_app, wait_for

SCRIPTS = pathlib.Path(__file__).resolve().parent.parent / "scripts" / "streaming"


def as_list(x):
    return x if isinstance(x, list) else [x]


def counters(job_id):
    out = {}
    for g in as_list(hs_get(f"/mapreduce/jobs/{job_id}/counters")["jobCounters"]["counterGroup"]):
        out[g["counterGroupName"].rsplit(".", 1)[-1]] = {c["name"]: c["totalCounterValue"] for c in as_list(g["counter"])}
    return out


def output_lines(path_glob):
    return hdfs_dfs("-cat", path_glob).splitlines()


def streaming(*args, check=True):
    """`hadoop jar hadoop-streaming.jar <args>` → (CompletedProcess, job_id). 스크립트는 namenode 컨테이너의 /tmp/streaming 에 있다."""
    p = hadoop("hadoop", "jar", STREAMING_JAR, *args, check=check)
    return p, app_id_from_output(p.stdout + p.stderr).replace("application_", "job_")


@pytest.fixture(scope="module", autouse=True)
def scripts_in_container():
    """호스트의 scripts/streaming/*.py 를 클라이언트(namenode) 컨테이너로 복사한다. -files 가 거기서 HDFS 로 올린다."""
    docker_exec(NN_CONTAINER, "mkdir", "-p", "/tmp/streaming")
    for f in SCRIPTS.glob("*.py"):
        docker_exec(NN_CONTAINER, "bash", "-c", f"cat > /tmp/streaming/{f.name} && chmod +x /tmp/streaming/{f.name}", input=f.read_text())


@pytest.fixture(scope="module")
def inputs(workdir):
    hdfs_dfs("-mkdir", f"{workdir}/in")
    hadoop("bash", "-c", f"printf 'apple banana apple\\ncherry banana apple\\n' | hdfs dfs -put - {workdir}/in/a.txt")
    hadoop("bash", "-c", f"printf 'banana durian\\napple\\n' | hdfs dfs -put - {workdir}/in/b.txt")
    return f"{workdir}/in"


def test_python_mapper_and_reducer_over_stdin_stdout(inputs, workdir):
    out = f"{workdir}/out1"
    p, job_id = streaming("-files", "/tmp/streaming/mapper.py,/tmp/streaming/reducer.py",
                          "-input", inputs, "-output", out, "-mapper", "mapper.py", "-reducer", "reducer.py")
    assert "Output directory:" in p.stdout and output_lines(f"{out}/part-00000") == ["apple\t4", "banana\t3", "cherry\t1", "durian\t1"]
    job = hs_get(f"/mapreduce/jobs/{job_id}")["job"]
    # 오해 → 실제: 스트리밍은 구 API(mapred.TextInputFormat) 라 mapreduce.job.maps=2 가 "힌트" 로 먹는다.
    # goalSize = 59B / 2 = 29B → a.txt(38B) 가 [0,29)+[29,38) 두 split, b.txt 한 split = 맵 3 개
    assert (job["mapsTotal"], job["reducesTotal"]) == (3, 1)
    assert job["name"].startswith("streamjob") and job["name"].endswith(".jar")
    # 스트리밍 출력 파일은 part-00000 (part-r- 가 아니다)
    assert "part-r-00000" not in hdfs_dfs("-ls", out)
    # 스크립트는 -files 로 HDFS 스테이징을 거쳐 각 태스크의 작업 디렉터리에 심링크된다
    assert counters(job_id)["TaskCounter"]["MAP_OUTPUT_RECORDS"] == 9


def test_reducer_receives_sorted_lines_one_at_a_time_not_grouped(inputs, workdir):
    """리듀서 stdin 은 '키별 묶음' 이 아니라 정렬된 (키, 값) 줄의 연속이다. 같은 키가 연속으로 오는 것만 보장된다."""
    out = f"{workdir}/out-trace"
    _, job_id = streaming("-files", "/tmp/streaming/mapper.py,/tmp/streaming/reducer.py", "-cmdenv", "LEARN_TRACE=1",
                          "-input", inputs, "-output", out, "-mapper", "mapper.py", "-reducer", "reducer.py")
    lines = output_lines(f"{out}/part-00000")
    trace = next(l for l in lines if l.startswith("__trace__")).split("\t")[1].split(",")
    assert trace == ["apple"] * 4 + ["banana"] * 3 + ["cherry", "durian"]          # 키 순 정렬, 같은 키는 연속, 값은 한 줄에 하나
    assert len(trace) == 9                                                           # combiner 가 없으니 맵 출력 9 줄 그대로
    assert sorted(l for l in lines if not l.startswith("__")) == ["apple\t4", "banana\t3", "cherry\t1", "durian\t1"]


def test_combiner_and_multiple_reducers(inputs, workdir):
    out = f"{workdir}/out-comb"
    # -D 같은 generic option 은 스트리밍 옵션(-cmdenv 등) 보다 앞에 와야 한다
    _, job_id = streaming("-D", "mapreduce.job.reduces=2", "-files", "/tmp/streaming/mapper.py,/tmp/streaming/reducer.py",
                          "-cmdenv", "LEARN_TRACE=1",
                          "-input", inputs, "-output", out, "-mapper", "mapper.py", "-combiner", "reducer.py", "-reducer", "reducer.py")
    files = sorted(l.split()[-1].rsplit("/", 1)[-1] for l in hdfs_dfs("-ls", out).splitlines() if l.startswith("-"))
    assert files == ["_SUCCESS", "part-00000", "part-00001"]
    traces = [l.split("\t")[1] for l in output_lines(f"{out}/part-*") if l.startswith("__trace__")]
    assert len(traces) == 2 and all(t for t in traces)
    # combiner(맵별 합침) 를 거쳤으니 리듀서는 키당 최대 '출력이 있는 맵 수'(2: a.txt 앞 split, b.txt) 줄만 받는다
    per_key = collections.Counter(k for t in traces for k in t.split(","))
    assert per_key == {"apple": 2, "banana": 2, "cherry": 1, "durian": 1}
    c = counters(job_id)["TaskCounter"]
    assert c["COMBINE_INPUT_RECORDS"] == 9 and c["COMBINE_OUTPUT_RECORDS"] == 6 and c["REDUCE_INPUT_RECORDS"] == 6
    # 리듀서가 2 개라 같은 키는 한 파일에만
    counts = collections.Counter(l.split("\t")[0] for l in output_lines(f"{out}/part-*") if not l.startswith("__"))
    assert set(counts.values()) == {1}


def test_map_only_job_with_zero_reducers_keeps_map_output_unsorted(inputs, workdir):
    out = f"{workdir}/out-maponly"
    _, job_id = streaming("-files", "/tmp/streaming/mapper.py", "-cmdenv", "LEARN_TAG_SPLIT=1", "-numReduceTasks", "0",
                          "-input", inputs, "-output", out, "-mapper", "mapper.py")
    files = sorted(l.split()[-1].rsplit("/", 1)[-1] for l in hdfs_dfs("-ls", out).splitlines() if l.startswith("-"))
    assert files == ["_SUCCESS", "part-00000", "part-00001", "part-00002"]        # 맵 3 개(job.maps=2 힌트로 a.txt 가 둘로)
    lines = output_lines(f"{out}/part-*")
    tags = sorted(l.split("\t")[1] for l in lines if l.startswith("__split__"))
    assert tags == [f"hdfs://namenode:8020{inputs}/a.txt:0", f"hdfs://namenode:8020{inputs}/a.txt:29", f"hdfs://namenode:8020{inputs}/b.txt:0"]
    # [29,38) split 은 줄 중간에서 시작하므로 다음 줄바꿈까지 건너뛰면 남는 게 없다 → 단어 0 개. 그래도 단어 합은 9
    words = [l for l in lines if not l.startswith("__")]
    assert len(words) == 9 and [l.split("\t")[0] for l in words] != sorted(l.split("\t")[0] for l in words)   # 정렬 안 됨
    assert hs_get(f"/mapreduce/jobs/{job_id}")["job"]["reducesTotal"] == 0
    # 힌트를 1 로 주면 파일당 split 하나 = 맵 2 개
    out2 = f"{workdir}/out-maponly2"
    _, job_id = streaming("-D", "mapreduce.job.maps=1", "-files", "/tmp/streaming/mapper.py", "-numReduceTasks", "0",
                          "-input", inputs, "-output", out2, "-mapper", "mapper.py")
    assert hs_get(f"/mapreduce/jobs/{job_id}")["job"]["mapsTotal"] == 2


def test_crashing_mapper_is_retried_then_the_job_fails(workdir):
    hdfs_dfs("-mkdir", f"{workdir}/boom")
    hadoop("bash", "-c", f"printf 'fine line\\nboom here\\n' | hdfs dfs -put - {workdir}/boom/x.txt")
    out = f"{workdir}/out-boom"
    p, job_id = streaming("-D", "mapreduce.map.maxattempts=2", "-D", "mapreduce.task.timeout=60000", "-files", "/tmp/streaming/crash_mapper.py,/tmp/streaming/reducer.py",
                          "-input", f"{workdir}/boom", "-output", out, "-mapper", "crash_mapper.py", "-reducer", "reducer.py", check=False)
    assert p.returncode != 0 and "Streaming Command Failed!" in p.stdout + p.stderr
    # 실패한 잡의 이력은 클라이언트가 끝난 뒤 조금 늦게 JobHistory 에 들어온다 (그 전엔 "job" 이 dict 가 아니다)
    def history_job():
        try:
            j = hs_get(f"/mapreduce/jobs/{job_id}").get("job")
        except Exception:
            return None
        return j if isinstance(j, dict) and j["state"] == "FAILED" else None

    job = wait_for(history_job, timeout=60, interval=2, what="JobHistory 에 실패 잡 등록")
    assert job["failedMapAttempts"] == 2                                              # maxattempts 만큼 시도하고 포기
    assert "Task failed task_" in job["diagnostics"] and "Job failed as tasks failed. failedMaps:1 failedReduces:0" in job["diagnostics"]
    # 입력 20B 가 job.maps=2 힌트로 두 split 이 되어 맵 2 개: "fine line" 맵은 성공, "boom here" 맵만 실패한다
    tasks = as_list(hs_get(f"/mapreduce/jobs/{job_id}/tasks")["tasks"]["task"])
    assert sorted(t["state"] for t in tasks if t["type"] == "MAP") == ["FAILED", "SUCCEEDED"]
    task = next(t for t in tasks if t["state"] == "FAILED")
    atts = as_list(hs_get(f"/mapreduce/jobs/{job_id}/tasks/{task['id']}/attempts")["taskAttempts"]["taskAttempt"])
    assert [a["state"] for a in atts] == ["FAILED", "FAILED"]
    assert all("PipeMapRed.waitOutputThreads(): subprocess failed with code 7" in a["diagnostics"] for a in atts)
    assert hadoop("hdfs", "dfs", "-test", "-e", f"{out}/_SUCCESS", check=False).returncode != 0   # 성공 마커 없음
    app = rm_app(job_id.replace("job_", "application_"))
    assert (app["state"], app["finalStatus"]) == ("FINISHED", "FAILED")
