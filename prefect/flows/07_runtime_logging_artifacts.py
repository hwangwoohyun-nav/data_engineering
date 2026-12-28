"""07장: 런타임 컨텍스트, 로깅, 아티팩트."""
import logging
import os

from prefect import flow, runtime, task
from prefect.artifacts import (Artifact, create_image_artifact, create_link_artifact, create_markdown_artifact,
                               create_progress_artifact, create_table_artifact, update_progress_artifact)
from prefect.context import FlowRunContext, TaskRunContext, get_run_context
from prefect.logging import get_run_logger
from prefect.runtime import deployment, flow_run, task_run

LIB_LOGGER = logging.getLogger("learnlib")


@task
def runtime_in_task(y: int) -> dict:
    ctx = get_run_context()
    return {"task_run_name": task_run.name, "task_name": task_run.task_name, "task_params": task_run.parameters,
            "task_run_count": task_run.run_count, "task_tags": task_run.tags, "task_id": str(task_run.id),
            "flow_run_name_from_task": flow_run.name, "flow_params_from_task": flow_run.parameters,
            "ctx_type": type(ctx).__name__, "flow_ctx_in_task": FlowRunContext.get() is not None,
            "task_ctx_in_task": TaskRunContext.get() is not None, "ui_url": task_run.ui_url}


@flow(name="learn-runtime")
def learn_runtime(x: int = 1) -> dict:
    ctx = get_run_context()
    return {"name": flow_run.name, "id": str(flow_run.id), "flow_name": flow_run.flow_name, "params": flow_run.parameters,
            "run_count": flow_run.run_count, "tags": flow_run.tags, "scheduled": flow_run.scheduled_start_time,
            "parent": flow_run.parent_flow_run_id, "root": str(flow_run.root_flow_run_id), "deployment": deployment.name,
            "deployment_id": deployment.id, "api_url": flow_run.api_url, "ui_url": flow_run.ui_url,
            "ctx_type": type(ctx).__name__, "task_ctx_in_flow": TaskRunContext.get() is not None,
            "version": flow_run.flow_version, "task": runtime_in_task.submit(2).result()}


@flow
def learn_runtime_child() -> dict:
    return {"child": learn_runtime(5), "parent_id": str(flow_run.id)}


@task
def logging_task(level_debug: bool = False):
    log = get_run_logger()
    log.info("task info %s", "ok")
    log.debug("task debug")
    log.warning("task warning")
    print("task print")
    LIB_LOGGER.info("lib info from task")


@task(log_prints=False)
def quiet_task():
    print("quiet print")


@flow(log_prints=True)
def learn_logging() -> str:
    log = get_run_logger()
    log.info("flow info")
    log.error("flow error")
    log.info("local only", extra={"send_to_api": False})
    print("flow print")
    logging_task()
    quiet_task()
    LIB_LOGGER.warning("lib warning from flow")
    return flow_run.name


@task
def progress_task() -> str:
    aid = create_progress_artifact(progress=0.0, description="batches")
    for i in (1, 2, 3):
        update_progress_artifact(artifact_id=aid, progress=i * 100 / 3)
    return str(aid)


@task
def table_task(key: str) -> str:
    return str(create_table_artifact(key=key, table=[{"id": 1, "v": "a"}, {"id": 2, "v": "b"}], description="rows"))


@flow
def learn_artifacts(key: str) -> dict:
    ids = {
        "md1": str(create_markdown_artifact(key=f"{key}-md", markdown="# v1", description="first")),
        "md2": str(create_markdown_artifact(key=f"{key}-md", markdown="# v2")),
        "nokey": str(create_markdown_artifact(markdown="no key")),
        "link": str(create_link_artifact(key=f"{key}-link", link="https://docs.prefect.io", link_text="docs")),
        "image": str(create_image_artifact(key=f"{key}-img", image_url="https://example.com/a.png")),
        "table": table_task.submit(f"{key}-table").result(),
        "progress": progress_task.submit().result(),
    }
    latest = Artifact.get(f"{key}-md")
    return {"ids": ids, "latest_md": latest.data, "latest_id": str(latest.id), "flow_run_id": str(flow_run.id)}
