"""07장. 센서: daemon 이 주기적으로(기본 30초) 평가 함수를 돌려 외부/내부 이벤트에 반응한다.
- @sensor: 폴링 + cursor(상태) + run_key(중복 방지) → RunRequest/SkipReason/SensorResult
- @asset_sensor / @multi_asset_sensor: materialization 이벤트에 반응
- @run_status_sensor / @run_failure_sensor: run 상태에 반응 (알림, 후속 job)
- SensorResult(dynamic_partitions_requests=...): 동적 파티션 추가 + 그 파티션 run 요청
"""
import dagster as dg


class FileConfig(dg.Config):
    filename: str


@dg.asset(group_name="ch07")
def ch07_processed(config: FileConfig) -> str:
    return config.filename


@dg.asset(group_name="ch07", deps=[ch07_processed])
def ch07_report() -> str:
    return "report"


ch07_process_job = dg.define_asset_job("ch07_process_job", selection=[ch07_processed])
ch07_report_job = dg.define_asset_job("ch07_report_job", selection=[ch07_report])


class FileSystem(dg.ConfigurableResource):
    """가짜 파일 시스템. 이름 → mtime."""
    files: dict[str, float] = {}

    def listing(self) -> dict[str, float]:
        return self.files


@dg.sensor(target=ch07_process_job, minimum_interval_seconds=10, default_status=dg.DefaultSensorStatus.STOPPED)
def ch07_file_sensor(context: dg.SensorEvaluationContext, fs: FileSystem):
    """cursor = 마지막으로 본 mtime. run_key = 파일명:mtime (같은 키의 요청은 daemon 이 무시)."""
    last = float(context.cursor) if context.cursor else 0.0
    newest = last
    for name, mtime in sorted(fs.listing().items()):
        if mtime <= last:
            continue
        yield dg.RunRequest(run_key=f"{name}:{mtime}", run_config=dg.RunConfig({"ch07_processed": FileConfig(filename=name)}), tags={"file": name})
        newest = max(newest, mtime)
    if newest == last:
        yield dg.SkipReason("새 파일 없음")
    context.update_cursor(str(newest))


@dg.asset_sensor(asset_key=dg.AssetKey("ch07_processed"), job=ch07_report_job)
def ch07_on_processed(context: dg.SensorEvaluationContext, asset_event: dg.EventLogEntry):
    """ch07_processed 가 materialize 될 때마다 (cursor 는 이벤트 storage id) report job 을 요청."""
    mat = asset_event.dagster_event.event_specific_data.materialization
    return dg.RunRequest(run_key=context.cursor, tags={"source_run": asset_event.run_id, "partition": str(mat.partition)})


@dg.asset(group_name="ch07")
def ch07_other() -> int:
    return 1


@dg.multi_asset_sensor(monitored_assets=[dg.AssetKey("ch07_processed"), dg.AssetKey("ch07_other")], job=ch07_report_job)
def ch07_when_both(context: dg.MultiAssetSensorEvaluationContext):
    """두 asset 이 모두 (cursor 이후) 새로 materialize 됐을 때만 한 번."""
    latest = context.latest_materialization_records_by_key()
    missing = [k.path[-1] for k, v in latest.items() if v is None]
    if missing:
        return dg.SkipReason(f"기다리는 중: {missing}")
    context.advance_all_cursors()
    return dg.RunRequest(run_key=None)


@dg.run_status_sensor(run_status=dg.DagsterRunStatus.SUCCESS, monitored_jobs=[ch07_process_job], request_job=ch07_report_job)
def ch07_after_process(context: dg.RunStatusSensorContext):
    """process job 이 성공하면 report job. monitored_jobs 가 없으면 코드 위치의 모든 run (자기 자신 포함 → 무한 루프 주의)."""
    return dg.RunRequest(run_key=context.dagster_run.run_id, tags={"source_job": context.dagster_run.job_name})


ALERTS: list[str] = []


@dg.run_failure_sensor()
def ch07_alert_on_failure(context: dg.RunFailureSensorContext):
    """실패 run 마다 알림 (Slack 대신 리스트)."""
    steps = [e.step_key for e in context.get_step_failure_events()]
    ALERTS.append(f"{context.dagster_run.job_name}: {steps}")


files_partitions = dg.DynamicPartitionsDefinition(name="ch07_files")


@dg.asset(group_name="ch07", partitions_def=files_partitions)
def ch07_per_file(context: dg.AssetExecutionContext) -> str:
    return context.partition_key


ch07_per_file_job = dg.define_asset_job("ch07_per_file_job", selection=[ch07_per_file])


@dg.sensor(target=ch07_per_file_job)
def ch07_new_file_partition(context: dg.SensorEvaluationContext, fs: FileSystem):
    """새 파일 = 새 동적 파티션. 파티션 추가 요청과 그 파티션의 run 요청을 함께 돌려준다 (daemon 이 추가를 먼저 적용)."""
    new = [name for name in sorted(fs.listing()) if not context.instance.has_dynamic_partition("ch07_files", name)]
    return dg.SensorResult(
        run_requests=[dg.RunRequest(partition_key=name) for name in new],
        dynamic_partitions_requests=[files_partitions.build_add_request(new)] if new else [],
        skip_reason=None if new else dg.SkipReason("새 파티션 없음"),
    )


@dg.definitions
def resources():
    return dg.Definitions(resources={"fs": FileSystem(files={"a.csv": 1.0, "b.csv": 2.0})})
