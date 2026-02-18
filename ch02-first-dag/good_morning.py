from airflow.sdk import DAG, task
from datetime import datetime
import json
import urllib.request

LATITUDE = 51.5074   # London — change to your city!
LONGITUDE = -0.1278

with DAG(
    dag_id="good_morning",
    start_date=datetime(2024, 1, 1),
    schedule="0 7 * * *",  # Every day at 7 AM
    catchup=False,
    tags=["tutorial", "weather"],
) as dag:

    @task()
    def fetch_weather() -> dict:
        """Fetch current weather from Open-Meteo API."""
        url = (
            f"https://api.open-meteo.com/v1/forecast"
            f"?latitude={LATITUDE}&longitude={LONGITUDE}"
            f"&current=temperature_2m,wind_speed_10m,weather_code"
            f"&temperature_unit=celsius"
        )
        with urllib.request.urlopen(url) as response:
            data = json.loads(response.read().decode())

        current = data["current"]
        return {
            "temperature": current["temperature_2m"],
            "wind_speed": current["wind_speed_10m"],
            "weather_code": current["weather_code"],
        }

    @task()
    def format_briefing(weather: dict) -> str:
        """Turn weather data into a human-readable briefing."""
        weather_descriptions = {
            0: "Clear sky ☀️",
            1: "Mainly clear 🌤",
            2: "Partly cloudy ⛅",
            3: "Overcast ☁️",
            45: "Foggy 🌫",
            51: "Light drizzle 🌦",
            61: "Light rain 🌧",
            71: "Light snow 🌨",
            95: "Thunderstorm ⛈",
        }

        code = weather["weather_code"]
        description = weather_descriptions.get(code, f"Weather code {code}")

        briefing = (
            f"🌅 Good Morning!\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"🌡  Temperature: {weather['temperature']}°C\n"
            f"💨 Wind: {weather['wind_speed']} km/h\n"
            f"🌤  Conditions: {description}\n"
            f"━━━━━━━━━━━━━━━━━━"
        )

        if weather["temperature"] < 5:
            briefing += "\n🧣 Bundle up — it's cold out there!"
        elif weather["temperature"] > 30:
            briefing += "\n🥵 Stay hydrated — it's a scorcher!"

        return briefing

    @task()
    def print_briefing(briefing: str):
        """Print the morning briefing."""
        print(briefing)

    weather_data = fetch_weather()
    briefing_text = format_briefing(weather_data)
    print_briefing(briefing_text)
