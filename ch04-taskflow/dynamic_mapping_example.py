"""Chapter 4: Dynamic Task Mapping example."""
from airflow.decorators import dag, task
from datetime import datetime
import os

@dag(schedule="@daily", start_date=datetime(2024, 1, 1), catchup=False)
def dynamic_file_processor():

    @task
    def get_file_list() -> list[str]:
        return [f for f in os.listdir("/data/inbox/") if f.endswith(".csv")]

    @task
    def process_file(file_path: str) -> dict:
        import pandas as pd
        df = pd.read_csv(f"/data/inbox/{file_path}")
        return {"file": file_path, "rows": len(df)}

    @task
    def summarize(results: list[dict]):
        total = sum(r["rows"] for r in results)
        print(f"Processed {len(results)} files, {total:,} total rows")

    files = get_file_list()
    results = process_file.expand(file_path=files)
    summarize(results)

dynamic_file_processor()
