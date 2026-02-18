"""Chapter 10: Reusable data quality check framework."""
from dataclasses import dataclass
from typing import Optional

@dataclass
class QualityCheck:
    name: str
    query: str
    expected_min: Optional[float] = None
    expected_max: Optional[float] = None
    expected_value: Optional[float] = None
    tolerance: float = 0.0

def run_quality_checks(hook, checks: list[QualityCheck], ds: str) -> dict:
    results, failures = [], []
    for check in checks:
        query = check.query.format(ds=ds)
        result = hook.get_first(query)[0]
        status, message = "PASS", ""
        if check.expected_value is not None:
            if abs(result - check.expected_value) > check.tolerance:
                status, message = "FAIL", f"got {result}, expected {check.expected_value}"
        if check.expected_min is not None and result < check.expected_min:
            status, message = "FAIL", f"got {result}, minimum is {check.expected_min}"
        if check.expected_max is not None and result > check.expected_max:
            status, message = "FAIL", f"got {result}, maximum is {check.expected_max}"
        results.append({"check": check.name, "result": result, "status": status})
        if status == "FAIL": failures.append(f"❌ {check.name}: {message}")
    if failures:
        raise ValueError(f"Quality checks failed for {ds}:\n" + "\n".join(failures))
    return {"checks_passed": len(results), "results": results}

DAILY_ORDER_CHECKS = [
    QualityCheck(name="Order count not zero",
                 query="SELECT COUNT(*) FROM orders WHERE order_date = '{ds}'", expected_min=1),
    QualityCheck(name="No null customer IDs",
                 query="SELECT COUNT(*) FROM orders WHERE order_date = '{ds}' AND customer_id IS NULL", expected_max=0),
    QualityCheck(name="Revenue sanity check",
                 query="SELECT SUM(amount) FROM orders WHERE order_date = '{ds}'",
                 expected_min=10000, expected_max=10000000),
    QualityCheck(name="No future dates",
                 query="SELECT COUNT(*) FROM orders WHERE created_at > NOW()", expected_max=0),
]
