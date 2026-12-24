"""notes/11-input-formats-partition-compress.md 의 증거: gzip 은 split 불가, split.maxsize/minsize, CombineTextInputFormat, KeyFieldBasedPartitioner/Comparator, 출력 압축, 정렬 범위."""
import collections

import pytest

from conftest import EXAMPLES_JAR, STREAMING_JAR, app_id_from_output, hadoop, hdfs_dfs, hs_get

NLINES = 76_000              # "ipsum <32 hex>\n" 39B × 76,000 = 2,964,000B. 난수라 gzip 1.51MB / bzip2 1.30MB 로밖에 안 줄어든다 (블록 1MB 기준 2 블록)
SIZE = 39 * NLINES


def as_list(x):
    return x if isinstance(x, list) else [x]


def job_info(job_id):
    return hs_get(f"/mapreduce/jobs/{job_id}")["job"]


def run_jar(jar, *args, check=True):
    p = hadoop("hadoop", "jar", jar, *args, check=check)
    return p, app_id_from_output(p.stdout + p.stderr).replace("application_", "job_")


def wordcount(inp, out, *opts):
    _, job_id = run_jar(EXAMPLES_JAR, "wordcount", *opts, inp, out)
    return job_info(job_id)


def files(path):
    return sorted(l.split()[-1].rsplit("/", 1)[-1] for l in hdfs_dfs("-ls", path).splitlines() if l.startswith("-"))


@pytest.fixture(scope="module")
def data(workdir):
    """같은 2.96MB 텍스트를 평문(블록 1MB)/평문(블록 128MB)/gzip/bzip2 로 올린다. (반복 문장은 압축하면 1MB 도 안 돼 블록 하나가 된다)"""
    gen = (
        "import random, gzip, bz2, shutil\n"
        "random.seed(11)\n"
        f"with open('/tmp/learn11.txt', 'w') as f:\n    [f.write('ipsum %032x\\n' % random.getrandbits(128)) for _ in range({NLINES})]\n"
        "for mod, ext in ((gzip, 'gz'), (bz2, 'bz2')):\n"
        "    with open('/tmp/learn11.txt', 'rb') as src, mod.open(f'/tmp/learn11.txt.{ext}', 'wb') as dst: shutil.copyfileobj(src, dst)\n"
    )
    hadoop("python3", "-", input=gen)
    assert hadoop("stat", "-c", "%s", "/tmp/learn11.txt").stdout.strip() == str(SIZE)
    for ext in ("gz", "bz2"):
        assert 1_000_000 < int(hadoop("stat", "-c", "%s", f"/tmp/learn11.txt.{ext}").stdout) < 2_000_000
    for name, blk in [("plain1m", "1m"), ("plain128m", "128m")]:
        hdfs_dfs("-mkdir", "-p", f"{workdir}/{name}")
        hdfs_dfs("-D", f"dfs.blocksize={blk}", "-put", "/tmp/learn11.txt", f"{workdir}/{name}/x.txt")
    for name, ext in [("gz", "gz"), ("bz2", "bz2")]:
        hdfs_dfs("-mkdir", "-p", f"{workdir}/{name}")
        hdfs_dfs("-D", "dfs.blocksize=1m", "-put", f"/tmp/learn11.txt.{ext}", f"{workdir}/{name}/x.txt.{ext}")
    hdfs_dfs("-mkdir", "-p", f"{workdir}/small")
    for i in range(5):
        hadoop("bash", "-c", f"printf 'w{i} w{i} common\\n' | hdfs dfs -put - {workdir}/small/{i}.txt")
    return workdir


def test_gzip_is_not_splittable_but_bzip2_is(data):
    plain = wordcount(f"{data}/plain1m", f"{data}/out-plain")
    gz = wordcount(f"{data}/gz", f"{data}/out-gz")
    bz2 = wordcount(f"{data}/bz2", f"{data}/out-bz2")
    assert plain["mapsTotal"] == 3                                   # 블록 1MB × 3
    assert gz["mapsTotal"] == 1                                      # gzip: 블록이 2 개라도 split 1 개
    assert bz2["mapsTotal"] == 2                                     # bzip2: 블록 단위로 split 가능
    # 압축 입력은 투명하게 풀려서 읽힌다 (확장자로 코덱 선택). 결과는 같다
    for out in ("out-plain", "out-gz", "out-bz2"):
        lines = hdfs_dfs("-cat", f"{data}/{out}/part-r-00000").splitlines()
        assert f"ipsum\t{NLINES}" in lines and len(lines) == NLINES + 1


def test_split_size_is_bounded_by_maxsize_and_minsize_not_only_block_size(data):
    # 블록 128MB 평문: 기본은 맵 1 개. maxsize 로 블록보다 잘게 쪼갠다
    assert wordcount(f"{data}/plain128m", f"{data}/out-128")["mapsTotal"] == 1
    assert wordcount(f"{data}/plain128m", f"{data}/out-128-max", "-D", "mapreduce.input.fileinputformat.split.maxsize=1000000")["mapsTotal"] == 3
    # 블록 1MB 평문: minsize 로 블록보다 크게 합친다 (split 이 블록 경계를 넘으면 지역성이 떨어진다)
    assert wordcount(f"{data}/plain1m", f"{data}/out-1m-min", "-D", "mapreduce.input.fileinputformat.split.minsize=10000000")["mapsTotal"] == 1
    # maxsize 1,000,000 과 3,000,000 바이트: 마지막 조각이 maxsize 의 10% 이하면 앞 split 에 붙는다 (SPLIT_SLOP 1.1)
    assert wordcount(f"{data}/plain128m", f"{data}/out-128-max2", "-D", "mapreduce.input.fileinputformat.split.maxsize=1400000")["mapsTotal"] == 3
    assert wordcount(f"{data}/plain128m", f"{data}/out-128-max3", "-D", "mapreduce.input.fileinputformat.split.maxsize=1450000")["mapsTotal"] == 2


def test_many_small_files_mean_many_maps_unless_combined(data):
    assert wordcount(f"{data}/small", f"{data}/out-small")["mapsTotal"] == 5
    # CombineTextInputFormat(스트리밍, 구 API) 은 여러 파일을 split 하나로 묶는다
    _, job_id = run_jar(STREAMING_JAR, "-D", "mapreduce.input.fileinputformat.split.maxsize=1000000",
                        "-inputformat", "org.apache.hadoop.mapred.lib.CombineTextInputFormat",
                        "-input", f"{data}/small", "-output", f"{data}/out-small-combined", "-mapper", "cat", "-reducer", "cat")
    assert job_info(job_id)["mapsTotal"] == 1
    # TextInputFormat 이 아니면 스트리밍 맵은 키(바이트 오프셋) 도 같이 받는다 (stream.map.input.ignoreKey 는 TextInputFormat 전용)
    lines = hdfs_dfs("-cat", f"{data}/out-small-combined/part-00000").splitlines()
    assert sorted(l.split("\t", 1)[1] for l in lines) == sorted(f"w{i} w{i} common" for i in range(5))
    assert {l.split("\t", 1)[0] for l in lines} == {"0"}


def test_key_field_based_partitioner_and_comparator(data):
    """(국가, 점수) 복합 키: 1 번째 필드로 파티셔닝, 2 번째 필드 숫자 내림차순 정렬 → 같은 국가는 한 파일에 점수 순으로."""
    hdfs_dfs("-mkdir", "-p", f"{data}/kv")
    rows = ["kr\t3\tc", "us\t10\tf", "kr\t12\ta", "jp\t7\td", "us\t2\te", "kr\t8\tb", "jp\t1\tg"]
    hadoop("hdfs", "dfs", "-put", "-", f"{data}/kv/rows.txt", input="\n".join(rows) + "\n")
    generic = ["-D", "mapreduce.job.reduces=2", "-D", "stream.num.map.output.key.fields=2",
               "-D", "mapreduce.partition.keypartitioner.options=-k1,1"]
    partitioner = ["-partitioner", "org.apache.hadoop.mapred.lib.KeyFieldBasedPartitioner"]
    # 파티셔닝만: 같은 국가는 한 파일에. 정렬은 키 전체(국가\t점수) 의 문자열 순 → 점수가 "10" < "2" < "3"
    run_jar(STREAMING_JAR, *generic, *partitioner, "-input", f"{data}/kv", "-output", f"{data}/out-part", "-mapper", "cat", "-reducer", "cat")
    parts = {f: hdfs_dfs("-cat", f"{data}/out-part/{f}").splitlines() for f in files(f"{data}/out-part") if f.startswith("part")}
    where = {c: {f for f, lines in parts.items() if any(l.startswith(c) for l in lines)} for c in ("kr", "us", "jp")}
    assert all(len(v) == 1 for v in where.values()) and len(parts) == 2
    kr_file = next(iter(where["kr"]))
    assert [l for l in parts[kr_file] if l.startswith("kr")] == ["kr\t12\ta", "kr\t3\tc", "kr\t8\tb"]       # 문자열 순
    # + 비교기: 2 번째 필드 숫자 내림차순 (secondary sort)
    run_jar(STREAMING_JAR, *generic, "-D", "mapreduce.job.output.key.comparator.class=org.apache.hadoop.mapred.lib.KeyFieldBasedComparator",
            "-D", "mapreduce.partition.keycomparator.options=-k1,1 -k2,2nr", *partitioner,
            "-input", f"{data}/kv", "-output", f"{data}/out-sorted", "-mapper", "cat", "-reducer", "cat")
    lines = [l for f in files(f"{data}/out-sorted") if f.startswith("part") for l in hdfs_dfs("-cat", f"{data}/out-sorted/{f}").splitlines()]
    assert [l for l in lines if l.startswith("kr")] == ["kr\t12\ta", "kr\t8\tb", "kr\t3\tc"]
    assert [l for l in lines if l.startswith("us")] == ["us\t10\tf", "us\t2\te"]
    # 기본 HashPartitioner 는 키 전체("kr\t3") 로 해시하므로 같은 국가가 흩어질 수 있다
    run_jar(STREAMING_JAR, "-D", "mapreduce.job.reduces=2", "-D", "stream.num.map.output.key.fields=2",
            "-input", f"{data}/kv", "-output", f"{data}/out-hash", "-mapper", "cat", "-reducer", "cat")
    parts = {f: hdfs_dfs("-cat", f"{data}/out-hash/{f}").splitlines() for f in files(f"{data}/out-hash") if f.startswith("part")}
    spread = {c: sum(1 for lines in parts.values() if any(l.startswith(c) for l in lines)) for c in ("kr", "us", "jp")}
    assert max(spread.values()) == 2                                 # 적어도 한 국가는 두 파일로 흩어진다


def test_output_compression_and_text_command(data):
    out = f"{data}/out-gzout"
    wordcount(f"{data}/small", out, "-D", "mapreduce.output.fileoutputformat.compress=true",
              "-D", "mapreduce.output.fileoutputformat.compress.codec=org.apache.hadoop.io.compress.GzipCodec")
    assert files(out) == ["_SUCCESS", "part-r-00000.gz"]
    magic = hadoop("bash", "-c", f"hdfs dfs -cat {out}/part-r-00000.gz | od -An -tx1 | head -c 12").stdout.split()
    assert magic[:2] == ["1f", "8b"]                                  # -cat 은 압축된 바이트 그대로 (gzip 매직)
    assert "common\t5" in hdfs_dfs("-text", f"{out}/part-r-00000.gz")   # -text 는 확장자로 코덱을 골라 풀어 준다
    # 압축 출력은 그대로 다음 잡의 입력이 된다
    assert wordcount(out, f"{data}/out-gzout2")["mapsTotal"] == 1


def test_sort_is_guaranteed_only_within_a_reducer(data):
    out = f"{data}/out-3r"
    wordcount(f"{data}/small", out, "-D", "mapreduce.job.reduces=3")
    parts = [hdfs_dfs("-cat", f"{out}/{f}").splitlines() for f in files(out) if f.startswith("part")]
    assert all(p == sorted(p) for p in parts)                        # 파일 안은 정렬
    concat = [l for p in parts for l in p]
    assert concat != sorted(concat)                                  # 이어 붙이면 정렬이 아니다
    assert sorted(l.split("\t")[0] for l in concat) == ["common"] + [f"w{i}" for i in range(5)]
