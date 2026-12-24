"""나쁜 예 2: 없는 모듈 import. 이 파일만 import_errors 에 잡히고 다른 DAG 는 정상 로드된다."""
import pendulum
import this_module_does_not_exist  # noqa: F401

from airflow.sdk import DAG
