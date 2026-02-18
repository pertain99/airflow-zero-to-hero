"""Dynamic Task Mapping Demo — discovers files at runtime, one task per file."""
import os, json
from datetime import datetime
from airflow.decorators import dag, task

@dag(dag_id="ch07_dynamic_mapping", schedule=None, start_date=datetime(2026, 1, 1),
     catchup=False, tags=["chapter-7", "dynamic"])
def ch07_dynamic_mapping():

    @task
    def setup_demo_files() -> str:
        base = "/tmp/airflow_ch07_dynamic"
        os.makedirs(base, exist_ok=True)
        files = {
            "orders_east.csv": "id,amount\n1,29.99\n2,49.99\n3,19.99\n",
            "orders_west.csv": "id,amount\n4,59.99\n5,39.99\n",
            "orders_eu.csv": "id,amount\n6,24.99\n7,34.99\n8,44.99\n9,14.99\n",
        }
        for name, content in files.items():
            with open(f"{base}/{name}", "w") as f: f.write(content)
        return base

    @task
    def list_files(base_dir: str) -> list[str]:
        return sorted(f for f in os.listdir(base_dir) if f.endswith(".csv"))

    @task
    def process_file(filename: str) -> dict:
        filepath = f"/tmp/airflow_ch07_dynamic/{filename}"
        with open(filepath) as f: lines = f.readlines()
        header = lines[0].strip().split(",")
        rows = [dict(zip(header, l.strip().split(","))) for l in lines[1:]]
        total = sum(float(r["amount"]) for r in rows)
        print(f"📄 {filename}: {len(rows)} rows, ${total:.2f}")
        return {"file": filename, "rows": len(rows), "total_amount": total}

    @task
    def summarize(results: list[dict]):
        total_rows = sum(r["rows"] for r in results)
        total_amount = sum(r["total_amount"] for r in results)
        print(f"📊 {len(results)} files, {total_rows} rows, ${total_amount:.2f}")

    base = setup_demo_files()
    files = list_files(base)
    processed = process_file.expand(filename=files)
    summarize(processed)

ch07_dynamic_mapping()
