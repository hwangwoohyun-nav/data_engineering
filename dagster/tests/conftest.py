"""Dagster 를 이 폴더 안에서 격리해 돌린다. ~/.dagster 나 DAGSTER_HOME 환경 변수를 건드리지 않는다.

- 기본: `dg.materialize(...)` 는 DagsterInstance.ephemeral() (메모리 저장소) 로 돈다. 테스트 간 상태를 공유하지 않는다.
- `instance` 픽스처: tmp_path 에 DAGSTER_HOME(sqlite 저장소) 를 만든 영속 인스턴스. 한 모듈 안의 테스트는 상태를 공유한다.
"""
import importlib
import os
import sys
from pathlib import Path

import pytest

TOPIC = Path(__file__).resolve().parent.parent
SRC = TOPIC / "src"
DEFS = SRC / "learn_dagster" / "defs"
os.environ.pop("DAGSTER_HOME", None)           # 사용자의 인스턴스를 테스트가 쓰지 않게


def chapter(name: str):
    """장별 정의 모듈. 예: chapter("01_assets") → learn_dagster.defs.01_assets (숫자로 시작하므로 import_module 로만 연다)."""
    return importlib.import_module(f"learn_dagster.defs.{name}")


@pytest.fixture(scope="module")
def instance(tmp_path_factory):
    """영속 인스턴스 (sqlite). DAGSTER_HOME 을 tmp 로 두고 dagster.yaml 없이 기본값으로 만든다."""
    from dagster import DagsterInstance

    home = tmp_path_factory.mktemp("dagster_home")
    with DagsterInstance.local_temp(str(home)) as inst:
        yield inst
