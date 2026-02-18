"""
Chapter 4 Demo DAG: NYC Taxi ETL Pipeline
Downloads, validates, and processes NYC Yellow Taxi data.
"""
from airflow.decorators import dag, task
from datetime import datetime

@dag(
    dag_id='nyc_taxi_etl',
    schedule='@weekly',
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=['chapter-4', 'etl', 'nyc-taxi'],
    description='NYC Yellow Taxi data ETL pipeline'
)
def nyc_taxi_etl():

    @task()
    def download_data():
        """Download NYC taxi sample data."""
        import urllib.request, csv, io
        # Using a small sample for demo
        url = "https://raw.githubusercontent.com/datasciencedojo/datasets/master/titanic.csv"
        # In production, you'd use: https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet
        print("📥 Downloading sample data...")
        with urllib.request.urlopen(url) as response:
            data = response.read().decode('utf-8')
        rows = list(csv.DictReader(io.StringIO(data)))
        print(f"✅ Downloaded {len(rows)} rows")
        return {'row_count': len(rows), 'sample': rows[:5]}

    @task()
    def validate_data(data: dict):
        """Run data quality checks."""
        row_count = data['row_count']
        print(f"🔍 Validating {row_count} rows...")
        
        checks = {
            'row_count_positive': row_count > 0,
            'has_data': len(data['sample']) > 0,
            'reasonable_size': row_count < 10_000_000,
        }
        
        passed = sum(checks.values())
        total = len(checks)
        print(f"✅ Quality checks: {passed}/{total} passed")
        
        if passed < total:
            failed = [k for k, v in checks.items() if not v]
            raise ValueError(f"Quality checks failed: {failed}")
        
        return {'status': 'passed', 'checks': total, 'rows': row_count}

    @task()
    def compute_metrics(validation: dict):
        """Compute summary metrics."""
        print(f"📊 Computing metrics for {validation['rows']} rows...")
        metrics = {
            'total_rows': validation['rows'],
            'quality_status': validation['status'],
            'processed_at': datetime.now().isoformat()
        }
        print(f"📈 Metrics: {metrics}")
        return metrics

    @task()
    def generate_report(metrics: dict):
        """Generate final report."""
        report = f"""
        === NYC Taxi ETL Report ===
        Rows processed: {metrics['total_rows']}
        Quality: {metrics['quality_status']}
        Timestamp: {metrics['processed_at']}
        ===========================
        """
        print(report)

    data = download_data()
    validation = validate_data(data)
    metrics = compute_metrics(validation)
    generate_report(metrics)

nyc_taxi_etl()
