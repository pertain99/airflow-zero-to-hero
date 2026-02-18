"""Chapter 13: Custom DataQualityOperator."""
from airflow.models import BaseOperator
from airflow.hooks.base import BaseHook
from typing import Any

class DataQualityOperator(BaseOperator):
    template_fields = ("checks", "ds")
    ui_color = "#e8f7e4"

    def __init__(self, conn_id: str, checks: list[dict], fail_on_error: bool = True,
                 alert_slack_channel: str = None, **kwargs):
        super().__init__(**kwargs)
        self.conn_id = conn_id
        self.checks = checks
        self.fail_on_error = fail_on_error
        self.alert_slack_channel = alert_slack_channel

    def execute(self, context: dict) -> dict:
        hook = BaseHook.get_hook(self.conn_id)
        results, failures = [], []
        for check in self.checks:
            query = check["query"]
            if hasattr(context, "get"): query = query.format(ds=context.get("ds"))
            result = hook.get_first(query)
            value = result[0] if result else None
            passed = True
            if "min" in check and value < check["min"]: passed = False
            if "max" in check and value > check["max"]: passed = False
            status = {"name": check["name"], "value": value, "passed": passed}
            results.append(status)
            if not passed: failures.append(status)
            self.log.info(f"{'✅' if passed else '❌'} {check['name']}: {value}")
        if failures and self.fail_on_error:
            msg = "\n".join(f"  ❌ {f['name']}: got {f['value']}" for f in failures)
            raise ValueError(f"Quality checks failed:\n{msg}")
        return {"total": len(results), "passed": len(results) - len(failures), "failed": len(failures)}
