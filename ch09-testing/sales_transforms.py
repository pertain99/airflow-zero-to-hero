"""dags/logic/sales_transforms.py — Pure Python business logic."""

def clean_sales_records(records: list[dict]) -> list[dict]:
    cleaned = []
    for record in records:
        if record["amount"] <= 0: continue
        record["amount_usd"] = record["amount"] * record["exchange_rate"]
        record["tax"] = calculate_tax(record["amount_usd"], record["tax_region"])
        record["category"] = categorize_sale(record["amount_usd"])
        record["date"] = record["date"].strftime("%Y-%m-%d")
        cleaned.append(record)
    return cleaned

def calculate_tax(amount_usd: float, region: str) -> float:
    TAX_RATES = {"nyc": 0.08875, "la": 0.095, "chicago": 0.10250, "default": 0.07}
    rate = TAX_RATES.get(region, TAX_RATES["default"])
    return round(amount_usd * rate, 2)

def categorize_sale(amount_usd: float) -> str:
    if amount_usd > 10000: return "high_value"
    elif amount_usd > 1000: return "medium_value"
    return "standard"
