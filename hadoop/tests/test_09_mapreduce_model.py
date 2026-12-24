"""notes/09-mapreduce-model.md 의 증거: 맵 수 = split 수, 리듀서 수 = part 파일 수, _SUCCESS, 셔플 파티셔닝, 카운터, JobHistory 태스크/시도."""
import collections
import re

import pytest

from conftest import EXAMPLES_JAR, app_id_from_output, hadoop, hdfs_dfs, hs_get, unique, wait_app


def run_job(*args, check=True):
    """`hadoop jar examples ...` 를 돌리고 (CompletedProcess, job_id) 를 돌려준다."""
    p = hadoop("hadoop", "jar", EXAMPLES_JAR, *args, check=check)
    return p, app_id_from_output(p.stdout + p.stderr).replace("application_", "job_")


def job(job_id):
    return hs_get(f"/mapreduce/jobs/{job_id}")["job"]


def counters(job_id):
    """{그룹 짧은 이름: {카운터: 합계}}"""
    out = {}
    for g in as_list(hs_get(f"/mapreduce/jobs/{job_id}/counters")["jobCounters"]["counterGroup"]):
        out[g["counterGroupName"].rsplit(".", 1)[-1]] = {c["name"]: c["totalCounterValue"] for c in as_list(g["counter"])}
    return out


def as_list(x):
    """JobHistory REST 는 원소가 하나면 리스트 대신 객체 하나를 준다."""
    return x if isinstance(x, list) else [x]


def tasks(job_id):
    return as_list(hs_get(f"/mapreduce/jobs/{job_id}/tasks")["tasks"]["task"])


def attempts(job_id, task_id):
    return as_list(hs_get(f"/mapreduce/jobs/{job_id}/tasks/{task_id}/attempts")["taskAttempts"]["taskAttempt"])


def output_files(path):
    return sorted(line.split()[-1].rsplit("/", 1)[-1] for line in hdfs_dfs("-ls", path).splitlines() if line.startswith("-"))


def read_counts(path_glob):
    out = {}
    for line in hdfs_dfs("-cat", path_glob).splitlines():
        w, n = line.split("\t")
        out[w] = int(n)
    return out


TEXT_A = "apple banana apple\ncherry banana apple\n"
TEXT_B = "banana durian\napple\n"


@pytest.fixture(scope="module")
def inputs(workdir):
    hdfs_dfs("-mkdir", f"{workdir}/in")
    hadoop("bash", "-c", f"printf '{TEXT_A}' | hdfs dfs -put - {workdir}/in/a.txt")
    hadoop("bash", "-c", f"printf '{TEXT_B}' | hdfs dfs -put - {workdir}/in/b.txt")
    return f"{workdir}/in"


def test_wordcount_one_map_per_small_file_and_one_reducer_by_default(inputs, workdir):
    out = f"{workdir}/out1"
    p, job_id = run_job("wordcount", inputs, out)
    assert "map 100% reduce 100%" in p.stdout + p.stderr
    j = job(job_id)
    assert (j["mapsTotal"], j["reducesTotal"], j["state"]) == (2, 1, "SUCCEEDED")   # 파일 2 개 → 맵 2, 기본 리듀서 1
    assert output_files(out) == ["_SUCCESS", "part-r-00000"]
    assert read_counts(f"{out}/part-r-00000") == {"apple": 4, "banana": 3, "cherry": 1, "durian": 1}
    # _SUCCESS 는 빈 파일, 출력은 키 순(리듀서 입력이 정렬되므로)
    assert hdfs_dfs("-cat", f"{out}/_SUCCESS") == ""
    assert [l.split("\t")[0] for l in hdfs_dfs("-cat", f"{out}/part-r-00000").splitlines()] == ["apple", "banana", "cherry", "durian"]


def test_existing_output_dir_is_refused_before_the_job_starts(inputs, workdir):
    p = hadoop("hadoop", "jar", EXAMPLES_JAR, "wordcount", inputs, f"{workdir}/out1", check=False)
    assert p.returncode != 0
    assert "FileAlreadyExistsException" in p.stderr and "Output directory" in p.stderr and "already exists" in p.stderr
    assert not re.search(r"application_\d+_\d+", p.stdout + p.stderr)                # 제출 전에 거부


def test_reducers_decide_part_files_and_each_key_goes_to_exactly_one(inputs, workdir):
    out = f"{workdir}/out3"
    _, job_id = run_job("wordcount", "-D", "mapreduce.job.reduces=3", inputs, out)
    assert job(job_id)["reducesTotal"] == 3
    assert output_files(out) == ["_SUCCESS", "part-r-00000", "part-r-00001", "part-r-00002"]
    seen = collections.Counter()
    merged = {}
    for part in output_files(out)[1:]:
        for w, n in read_counts(f"{out}/{part}").items():
            seen[w] += 1
            merged[w] = n
    assert merged == {"apple": 4, "banana": 3, "cherry": 1, "durian": 1}
    assert set(seen.values()) == {1}                                                 # 같은 키는 한 리듀서에만
    # 리듀서 0 개면 맵 출력이 그대로 part-m 으로 나온다 (셔플/정렬 없음, 키 중복).
    # 오해 → 실제: combiner 도 안 돈다 (정렬/스필 단계에서 돌기 때문) → 단어마다 (단어, 1) 9 줄
    out0 = f"{workdir}/out0"
    _, job_id = run_job("wordcount", "-D", "mapreduce.job.reduces=0", inputs, out0)
    assert job(job_id)["reducesTotal"] == 0
    assert output_files(out0) == ["_SUCCESS", "part-m-00000", "part-m-00001"]
    lines = hdfs_dfs("-cat", f"{out0}/part-m-*").splitlines()
    assert len(lines) == 9 and set(l.split("\t")[1] for l in lines) == {"1"}
    assert "COMBINE_INPUT_RECORDS" not in counters(job_id)["TaskCounter"]          # combiner 카운터 자체가 없다
    assert sum(int(l.split("\t")[1]) for l in lines if l.startswith("apple\t")) == 4


def test_map_count_comes_from_input_splits_not_from_job_maps(workdir):
    """3MB 파일을 블록 1MB 로 올리면 split 3 개 → 맵 3 개. mapreduce.job.maps 는 힌트라 무시된다."""
    hdfs_dfs("-mkdir", f"{workdir}/big")
    hadoop("bash", "-c", f"yes 'lorem ipsum dolor' | head -c 3000000 | hdfs dfs -D dfs.blocksize=1m -put - {workdir}/big/3mb.txt")
    _, job_id = run_job("wordcount", "-D", "mapreduce.job.maps=10", f"{workdir}/big", f"{workdir}/out-big")
    j = job(job_id)
    assert j["mapsTotal"] == 3
    c = counters(job_id)
    # 오해 → 실제: BYTES_READ 는 파일 크기보다 크다. 앞 두 split 이 경계에 걸친 줄을 마저 읽으며 버퍼(4096) 만큼 더 읽는다
    assert c["FileInputFormatCounter"]["BYTES_READ"] == 3000000 + 2 * 4096
    assert c["TaskCounter"]["MAP_INPUT_RECORDS"] == 3000000 // len("lorem ipsum dolor\n") + 1   # 마지막 줄은 잘린 조각
    # 블록 경계에 걸친 줄은 앞 split 이 끝까지 읽고 뒤 split 은 그 줄을 건너뛴다 → 합이 정확히 줄 수
    assert read_counts(f"{workdir}/out-big/part-r-00000")["ipsum"] == 3000000 // len("lorem ipsum dolor\n") + (1 if 3000000 % 18 >= 12 else 0)


def test_counters_describe_the_data_flow(inputs, workdir):
    _, job_id = run_job("wordcount", "-D", "mapreduce.job.reduces=2", inputs, f"{workdir}/out-cnt")
    c = counters(job_id)
    t = c["TaskCounter"]
    assert t["MAP_INPUT_RECORDS"] == 4                      # 줄 수
    assert t["MAP_OUTPUT_RECORDS"] == 9                     # 단어 수
    assert t["COMBINE_INPUT_RECORDS"] == 9 and t["COMBINE_OUTPUT_RECORDS"] == 6      # 파일별 (단어,수) 쌍: a 3 + b 3
    assert t["REDUCE_INPUT_GROUPS"] == 4                    # 고유 키
    assert t["REDUCE_INPUT_RECORDS"] == 6 and t["REDUCE_OUTPUT_RECORDS"] == 4
    assert c["JobCounter"]["TOTAL_LAUNCHED_MAPS"] == 2 and c["JobCounter"]["TOTAL_LAUNCHED_REDUCES"] == 2
    assert c["FileSystemCounter"]["HDFS_BYTES_READ"] >= len(TEXT_A) + len(TEXT_B)
    # 같은 숫자를 CLI 로도 본다
    out = hadoop("mapred", "job", "-counter", job_id, "org.apache.hadoop.mapreduce.TaskCounter", "MAP_INPUT_RECORDS").stdout
    assert out.strip().splitlines()[-1] == "4"


def test_jobhistory_shows_tasks_attempts_and_containers(workdir):
    _, job_id = run_job("wordcount", "-D", "mapreduce.job.reduces=2", f"{workdir}/in", f"{workdir}/out-hist")
    ts = tasks(job_id)
    assert collections.Counter(t["type"] for t in ts) == {"MAP": 2, "REDUCE": 2}
    assert {t["state"] for t in ts} == {"SUCCEEDED"}
    assert all(t["successfulAttempt"].startswith("attempt_") for t in ts)
    for t in ts:
        atts = attempts(job_id, t["id"])
        assert len(atts) == 1 and atts[0]["state"] == "SUCCEEDED"
        assert re.fullmatch(r"container_\d+_\d+_01_\d{6}", atts[0]["assignedContainerId"])
        assert atts[0]["nodeHttpAddress"].startswith("nodemanager")
    # 리듀스 시도엔 셔플/정렬/리듀스 단계 시각이 따로 있다
    r = next(t for t in ts if t["type"] == "REDUCE")
    att = attempts(job_id, r["id"])[0]
    assert att["shuffleFinishTime"] <= att["mergeFinishTime"] <= att["finishTime"]
    assert att["elapsedShuffleTime"] >= 0 and att["elapsedReduceTime"] >= 0
    # AM 컨테이너는 _000001, 태스크 컨테이너는 그 뒤 번호
    j = job(job_id)
    assert j["uberized"] is False and j["queue"] == "root.default" and j["user"] == "hadoop"
    assert hadoop("mapred", "job", "-status", job_id).stdout.count("Job state: SUCCEEDED") == 1


def test_speculative_execution_is_on_by_default_but_needs_a_slow_task(workdir):
    """설정만 확인한다: 기본값 true, 실제 추측 실행은 느린 태스크가 있어야 일어난다."""
    assert hadoop("hdfs", "getconf", "-confKey", "mapreduce.map.speculative").stdout.strip() == "true"
    assert hadoop("hdfs", "getconf", "-confKey", "mapreduce.reduce.speculative").stdout.strip() == "true"
    _, job_id = run_job("wordcount", f"{workdir}/in", f"{workdir}/out-spec")
    c = counters(job_id)["JobCounter"]
    assert c["TOTAL_LAUNCHED_MAPS"] == 2 and c.get("NUM_KILLED_MAPS", 0) == 0      # 짧은 잡엔 추측 실행이 안 생긴다
