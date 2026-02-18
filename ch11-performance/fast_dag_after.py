"""Chapter 11: OPTIMIZED version of the slow DAG."""
from datetime import datetime, timedelta
from airflow.decorators import dag, task
from airflow.sensors.filesystem import FileSensor

@dag(schedule='@hourly', start_date=datetime(2024, 1, 1), catchup=False,
     max_active_runs=3, default_args={'retries': 3, 'retry_delay': timedelta(minutes=2)},
     tags=['weather', 'etl'])
def weather_etl_fast():

    wait_for_data = FileSensor(
        task_id='wait_for_data', filepath='/data/incoming/weather.csv',
        timeout=7200, deferrable=True)

    @task
    def get_config():
        return {'api_key': 'demo', 'cities': ['NYC', 'LA', 'Chicago']}

    @task
    def process_city(city: str, api_key: str) -> str:
        output_path = f'/tmp/weather_{city}.json'
        import json
        with open(output_path, 'w') as f:
            json.dump({"city": city, "temp": 72}, f)
        return output_path

    @task(pool='warehouse_pool', pool_slots=1)
    def load_to_warehouse(file_paths: list[str]):
        print(f"Loading {len(file_paths)} files")
        return len(file_paths)

    config = get_config()
    city_files = process_city.partial(api_key=config['api_key']).expand(city=config['cities'])
    wait_for_data >> config >> city_files >> load_to_warehouse(city_files)

weather_etl_fast()
