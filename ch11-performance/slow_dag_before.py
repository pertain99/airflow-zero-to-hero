"""Chapter 11: INTENTIONALLY SLOW DAG — for optimization exercise.
DO NOT deploy to production!
"""
import pandas as pd
import requests
import json
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor

# 🚨 PROBLEM 1: Heavy imports and API call at parse time
# API_KEY = requests.get('https://config-service/api-key').text
# CONFIG = json.loads(requests.get('https://config-service/config').text)
API_KEY = "demo_key"
CITIES = ['NYC', 'LA', 'Chicago']

dag = DAG('weather_etl_slow', schedule='@hourly',
          start_date=datetime(2024, 1, 1), catchup=True)

wait_for_data = FileSensor(
    task_id='wait_for_data', filepath='/data/incoming/weather.csv',
    poke_interval=30, timeout=7200, mode='poke', dag=dag)

def process_all_cities(**context):
    results = []
    for city in CITIES:
        print(f"Processing {city}")
        results.append({"city": city, "temp": 72})
    return results  # 🚨 XCom abuse if large

process_task = PythonOperator(
    task_id='process_cities', python_callable=process_all_cities, dag=dag)

wait_for_data >> process_task
