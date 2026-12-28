"""13장: Pipes 외부 프로세스 쪽 코드. dagster 가 아니라 dagster_pipes 만 import 한다 (어느 환경에서든 돌 수 있게)."""
import os
import sys

from dagster_pipes import PipesContext, open_dagster_pipes


def main() -> None:
    with open_dagster_pipes() as ctx:
        mode = ctx.get_extra("mode") if "mode" in ctx.extras else "single"
        ctx.log.info(f"external process started mode={mode}")
        print("stdout from external process")
        print("stderr from external process", file=sys.stderr)
        if mode == "single":
            ctx.report_asset_materialization(
                metadata={"rows": 3, "pid": os.getpid(), "env_seen": os.environ.get("CH13_ENV", ""),
                          "url": {"type": "url", "raw_value": "http://example.com"}, "cols": {"type": "json", "raw_value": ["a", "b"]}},
                data_version="v1",
            )
            ctx.report_custom_message({"summary": [1, 2, 3]})
        elif mode == "context":
            ctx.report_custom_message({
                "asset_key": ctx.asset_key, "run_id": ctx.run_id, "job_name": ctx.job_name, "retry_number": ctx.retry_number,
                "code_version": ctx.code_version, "is_partition_step": ctx.is_partition_step, "extras": dict(ctx.extras),
                "env": {k: bool(v) for k, v in os.environ.items() if k.startswith("DAGSTER_PIPES")},
            })
            ctx.report_asset_materialization(metadata={"n": 1})
        elif mode == "partition":
            ctx.report_custom_message({"partition_key": ctx.partition_key, "range": dict(ctx.partition_key_range), "window": dict(ctx.partition_time_window)})
            ctx.report_asset_materialization(metadata={"partition": ctx.partition_key})
        elif mode == "multi":
            for key, n in (("ch13_orders", 10), ("ch13_users", 4)):
                ctx.report_asset_materialization(asset_key=key, metadata={"count": n})
        elif mode == "check":
            ctx.report_asset_check(check_name="ch13_single_positive", passed=ctx.get_extra("rows") > 0, asset_key="ch13_single", metadata={"rows": ctx.get_extra("rows")}, severity="WARN")
        elif mode == "twice":
            ctx.report_asset_materialization(metadata={"n": 1})
            ctx.report_asset_materialization(metadata={"n": 2})
        elif mode == "crash":
            ctx.log.warning("about to fail")
            raise RuntimeError("external code failed")
        elif mode == "silent":
            pass


if __name__ == "__main__":
    main()
