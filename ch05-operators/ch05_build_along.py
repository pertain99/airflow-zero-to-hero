"""Daily Animal Facts Pipeline — demonstrates multiple operator types."""
from datetime import datetime, timedelta
from airflow.decorators import dag, task
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
import json, os

@dag(dag_id="ch05_build_along", start_date=datetime(2026, 1, 1),
     schedule=None, catchup=False, tags=["chapter-5", "build-along"],
     default_args={"retries": 2, "retry_delay": timedelta(minutes=1)})
def ch05_build_along():

    start = EmptyOperator(task_id="start")

    setup_dirs = BashOperator(
        task_id="setup_directories",
        bash_command='mkdir -p /tmp/airflow_ch05/{{ ds_nodash }}/{raw,processed,reports} && echo "✅ Created workspace"',
    )

    fetch_cats = SimpleHttpOperator(
        task_id="fetch_cat_facts", http_conn_id="cat_facts_api",
        endpoint="facts?limit=10", method="GET",
        response_filter=lambda r: json.loads(r.text)["data"], log_response=True,
    )

    fetch_dogs = SimpleHttpOperator(
        task_id="fetch_dog_facts", http_conn_id="dog_facts_api",
        endpoint="facts", method="GET",
        response_filter=lambda r: json.loads(r.text)["data"], log_response=True,
    )

    @task()
    def validate_cat_data(facts: list) -> dict:
        if not facts: raise ValueError("No cat facts returned!")
        valid = [{"text": f["fact"], "length": f["length"], "source": "catfact.ninja"}
                 for f in facts if f.get("fact") and len(f["fact"]) > 10]
        if not valid: raise ValueError("All cat facts invalid!")
        return {"source": "cats", "facts": valid, "count": len(valid)}

    @task()
    def validate_dog_data(facts: list) -> dict:
        if not facts: raise ValueError("No dog facts returned!")
        valid = [{"text": f["attributes"]["body"], "length": len(f["attributes"]["body"]), "source": "dogapi.dog"}
                 for f in facts if f.get("attributes", {}).get("body", "") and len(f["attributes"]["body"]) > 10]
        if not valid: raise ValueError("All dog facts invalid!")
        return {"source": "dogs", "facts": valid, "count": len(valid)}

    @task()
    def combine_and_enrich(cat_data: dict, dog_data: dict, **kwargs):
        all_facts = [
            {**f, "extraction_date": kwargs["ds"], "word_count": len(f["text"].split())}
            for f in cat_data["facts"] + dog_data["facts"]
        ]
        all_facts.sort(key=lambda x: x["length"], reverse=True)
        combined = {"metadata": {"extraction_date": kwargs["ds"], "total_facts": len(all_facts),
                                  "sources": {"cats": cat_data["count"], "dogs": dog_data["count"]}},
                    "facts": all_facts}
        output_path = f"/tmp/airflow_ch05/{kwargs['ds_nodash']}/processed/all_facts.json"
        with open(output_path, "w") as f: json.dump(combined, f, indent=2)
        return output_path

    verify_output = BashOperator(
        task_id="verify_output",
        bash_command="""
            set -e
            FILE="/tmp/airflow_ch05/{{ ds_nodash }}/processed/all_facts.json"
            python3 -c "import json; d=json.load(open('$FILE')); assert d['metadata']['total_facts'] >= 5"
            echo "✅ All quality checks passed!"
        """,
    )

    @task()
    def generate_report(**kwargs):
        with open(f"/tmp/airflow_ch05/{kwargs['ds_nodash']}/processed/all_facts.json") as f:
            data = json.load(f)
        meta, facts = data["metadata"], data["facts"]
        avg_len = sum(f["length"] for f in facts) / len(facts)
        print(f"📊 {meta['total_facts']} facts | Avg length: {avg_len:.0f} chars")
        report_path = f"/tmp/airflow_ch05/{kwargs['ds_nodash']}/reports/summary.txt"
        with open(report_path, "w") as f: f.write(f"Facts: {meta['total_facts']}, Avg: {avg_len:.0f}")
        return report_path

    end = EmptyOperator(task_id="end")

    cat_validated = validate_cat_data(fetch_cats.output)
    dog_validated = validate_dog_data(fetch_dogs.output)
    start >> setup_dirs >> [fetch_cats, fetch_dogs]
    combined_path = combine_and_enrich(cat_validated, dog_validated)
    combined_path >> verify_output >> generate_report() >> end

ch05_build_along()
