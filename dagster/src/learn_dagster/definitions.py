"""코드 로케이션 진입점. defs/ 아래 장별 모듈의 Definitions 를 전부 모은다 (dg dev / dg list defs 가 이 함수를 로드한다)."""
from pathlib import Path

from dagster import definitions, load_from_defs_folder


@definitions
def defs():
    return load_from_defs_folder(path_within_project=Path(__file__).parent)
