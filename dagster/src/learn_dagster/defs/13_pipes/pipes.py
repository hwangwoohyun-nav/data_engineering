"""13장: Dagster Pipes. 오케스트레이션 쪽: PipesSubprocessClient 로 외부 스크립트를 띄우고 결과를 받는다."""
import json
import os
import shutil
import subprocess
import sys

import dagster as dg
from dagster_pipes import decode_param

GROUP = "ch13"
SCRIPT = dg.file_relative_path(__file__, "external_code.py")
PYTHON = sys.executable or shutil.which("python")


def run_script(client: dg.PipesSubprocessClient, context, mode: str, **extras) -> dg.PipesClientCompletedInvocation:
    return client.run(command=[PYTHON, SCRIPT], context=context, extras={"mode": mode, **extras}, env={"CH13_ENV": "from-dagster"})


@dg.asset(group_name=GROUP, code_version="v3")
def ch13_single(context: dg.AssetExecutionContext, pipes_subprocess_client: dg.PipesSubprocessClient) -> dg.MaterializeResult:
    return run_script(pipes_subprocess_client, context, "single").get_materialize_result()


@dg.asset(group_name=GROUP, deps=[ch13_single])
def ch13_summary(context: dg.AssetExecutionContext, pipes_subprocess_client: dg.PipesSubprocessClient) -> dg.Output[list]:
    """custom message 로 받은 작은 데이터를 Output 값으로 (하류가 IO manager 로 읽는다)."""
    invocation = run_script(pipes_subprocess_client, context, "single")
    [message] = invocation.get_custom_messages()
    return dg.Output(message["summary"], metadata=invocation.get_materialize_result().metadata)


@dg.asset(group_name=GROUP, code_version="ctx-1")
def ch13_context_probe(context: dg.AssetExecutionContext, pipes_subprocess_client: dg.PipesSubprocessClient) -> dg.Output[dict]:
    invocation = run_script(pipes_subprocess_client, context, "context", foo="bar")
    return dg.Output(invocation.get_custom_messages()[0], metadata=invocation.get_materialize_result().metadata)


@dg.asset(group_name=GROUP, partitions_def=dg.DailyPartitionsDefinition(start_date="2026-01-01"))
def ch13_daily(context: dg.AssetExecutionContext, pipes_subprocess_client: dg.PipesSubprocessClient) -> dg.Output[dict]:
    invocation = run_script(pipes_subprocess_client, context, "partition")
    return dg.Output(invocation.get_custom_messages()[0], metadata=invocation.get_materialize_result().metadata)


@dg.multi_asset(specs=[dg.AssetSpec("ch13_orders", group_name=GROUP), dg.AssetSpec("ch13_users", group_name=GROUP)])
def ch13_multi(context: dg.AssetExecutionContext, pipes_subprocess_client: dg.PipesSubprocessClient):
    return run_script(pipes_subprocess_client, context, "multi").get_results()


@dg.asset_check(asset=ch13_single)
def ch13_single_positive(context: dg.AssetCheckExecutionContext, pipes_subprocess_client: dg.PipesSubprocessClient) -> dg.AssetCheckResult:
    return run_script(pipes_subprocess_client, context.op_execution_context, "check", rows=3).get_asset_check_result()


class ModeConfig(dg.Config):
    mode: str = "silent"


@dg.asset(group_name=GROUP)
def ch13_misbehaving(context: dg.AssetExecutionContext, config: ModeConfig, pipes_subprocess_client: dg.PipesSubprocessClient) -> dg.MaterializeResult:
    """mode=twice(같은 키 두 번 보고), crash(예외), silent(보고 없음) 의 동작을 본다."""
    return run_script(pipes_subprocess_client, context, config.mode).get_materialize_result()


@dg.asset(group_name=GROUP)
def ch13_manual_session(context: dg.AssetExecutionContext):
    """클라이언트 없이 open_pipes_session 으로 직접 띄우기 (커스텀 환경의 뼈대)."""
    with dg.open_pipes_session(context=context, extras={"mode": "single"}, context_injector=dg.PipesTempFileContextInjector(), message_reader=dg.PipesTempFileMessageReader()) as session:
        env = session.get_bootstrap_env_vars()
        context.log.info("bootstrap " + json.dumps({k: decode_param(v) for k, v in env.items()}))        # 외부 프로세스에 넘기는 것: 두 env var (context/messages 위치)
        context.log.info("payload " + json.dumps(sorted(json.load(open(decode_param(env["DAGSTER_PIPES_CONTEXT"])["path"])))))
        proc = subprocess.run([PYTHON, SCRIPT], env={**os.environ, **env}, capture_output=True, text=True)
        context.log.info(f"external exit {proc.returncode}: {proc.stdout.strip()}")
    yield from session.get_results()                                                                  # 닫힌 뒤 남은 결과까지


@dg.definitions
def resources():
    return dg.Definitions(resources={"pipes_subprocess_client": dg.PipesSubprocessClient()})
