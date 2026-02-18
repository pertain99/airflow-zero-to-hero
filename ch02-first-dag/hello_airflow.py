"""
Chapter 2 Demo DAG: Your First DAG
A simple "Good Morning" pipeline that fetches weather data.
"""
from airflow.decorators import dag, task
from datetime import datetime
import json

@dag(
    dag_id='hello_airflow',
    schedule='@daily',
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=['chapter-2', 'tutorial'],
    description='Your very first Airflow DAG - Good Morning Pipeline'
)
def hello_airflow():

    @task()
    def get_weather():
        """Fetch weather data from Open-Meteo API."""
        import urllib.request
        url = "https://api.open-meteo.com/v1/forecast?latitude=51.05&longitude=-114.07&current_weather=true"
        with urllib.request.urlopen(url) as response:
            data = json.loads(response.read())
        weather = data['current_weather']
        print(f"🌡️ Calgary: {weather['temperature']}°C, Wind: {weather['windspeed']} km/h")
        return weather

    @task()
    def get_greeting(weather: dict):
        """Generate a greeting based on weather."""
        temp = weather['temperature']
        if temp < -10:
            msg = "Bundle up! It's freezing out there! 🥶"
        elif temp < 10:
            msg = "Grab a jacket, it's chilly! 🧥"
        elif temp < 25:
            msg = "Beautiful day ahead! ☀️"
        else:
            msg = "Stay cool, it's hot! 🔥"
        print(f"Good Morning! {msg} ({temp}°C)")
        return msg

    @task()
    def save_report(greeting: str, weather: dict):
        """Save the morning report."""
        report = {
            'date': datetime.now().isoformat(),
            'temperature': weather['temperature'],
            'greeting': greeting
        }
        print(f"📋 Morning Report: {json.dumps(report, indent=2)}")
        return report

    weather = get_weather()
    greeting = get_greeting(weather)
    save_report(greeting, weather)

hello_airflow()
