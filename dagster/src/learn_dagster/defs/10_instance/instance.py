"""10장: 인스턴스와 이벤트 로그. 코드/데이터 버전 태그, 관찰 가능한 외부 입력, 외부 asset 과 runless 이벤트, 컴퓨트 로그."""
import hashlib
import os
from pathlib import Path

import dagster as dg

GROUP = "ch10"
DEFAULT_INPUT = Path(__file__).resolve().parents[4] / ".dagster" / "ch10_input.txt"   # dagster/.dagster/ (gitignore)


def input_path() -> Path:
    return Path(os.environ.get("CH10_INPUT_FILE", DEFAULT_INPUT))


def read_input() -> str:
    p = input_path()
    if not p.exists():
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text("10")
    return p.read_text().strip()


@dg.observable_source_asset(group_name=GROUP)
def ch10_input_file() -> dg.DataVersion:
    """외부 파일. 관찰(observe) 하면 내용 해시가 data version 으로 기록된다."""
    return dg.DataVersion(hashlib.sha256(read_input().encode()).hexdigest()[:12])


@dg.asset(group_name=GROUP, code_version="v1", deps=[ch10_input_file])
def ch10_number() -> dg.Output[int]:
    """값으로 data version 을 직접 준다: 값이 같으면 코드가 바뀌어도 하류는 최신."""
    value = int(read_input())
    return dg.Output(value, data_version=dg.DataVersion(str(value)))


@dg.asset(group_name=GROUP, code_version="v1")
def ch10_doubled(ch10_number: int) -> int:
    return ch10_number * 2


@dg.asset(group_name=GROUP)
def ch10_unversioned() -> int:
    """code_version 이 없으면 run id 가 코드 버전 → materialize 마다 data version 이 바뀐다."""
    return 1


@dg.asset(group_name=GROUP)
def ch10_noisy() -> int:
    print("hello from ch10_noisy")                                                                   # compute log 로 캡처된다
    return 1


ch10_landing = dg.AssetSpec("ch10_landing", group_name=GROUP, description="파트너가 SFTP 로 떨구는 파일 (Dagster 가 만들지 않는다)")


@dg.asset(group_name=GROUP, deps=[ch10_landing])
def ch10_cleaned() -> int:
    return 1


@dg.sensor(target=[ch10_cleaned], minimum_interval_seconds=30)
def ch10_landing_sensor(context: dg.SensorEvaluationContext) -> dg.SensorResult:
    """외부 시스템을 폴링해 외부 asset 의 materialization 을 보고하고 하류 run 을 요청한다."""
    mtime = input_path().stat().st_mtime if input_path().exists() else 0.0
    if context.cursor is not None and float(context.cursor) >= mtime:
        return dg.SensorResult()
    return dg.SensorResult(
        asset_events=[dg.AssetMaterialization(asset_key=ch10_landing.key, metadata={"mtime": mtime})],
        run_requests=[dg.RunRequest(run_key=str(mtime))],
        cursor=str(mtime),
    )


ch10_observe_job = dg.define_asset_job("ch10_observe_job", selection=[ch10_input_file])            # 관찰만 하는 job (materialize 와 섞을 수 없다)
