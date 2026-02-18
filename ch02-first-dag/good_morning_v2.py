from airflow.sdk import DAG, task
from datetime import datetime
import json
import urllib.request

LATITUDE = 51.5074
LONGITUDE = -0.1278

with DAG(
    dag_id="good_morning_v2",
    start_date=datetime(2024, 1, 1),
    schedule="0 7 * * *",
    catchup=False,
    tags=["tutorial", "morning"],
) as dag:

    @task()
    def fetch_weather() -> dict:
        """Fetch current weather from Open-Meteo."""
        url = (
            f"https://api.open-meteo.com/v1/forecast"
            f"?latitude={LATITUDE}&longitude={LONGITUDE}"
            f"&current=temperature_2m,weather_code"
        )
        with urllib.request.urlopen(url) as response:
            data = json.loads(response.read().decode())
        current = data["current"]
        return {
            "temp": current["temperature_2m"],
            "code": current["weather_code"],
        }

    @task()
    def fetch_quote() -> str:
        """Fetch a random inspirational quote."""
        url = "https://api.quotable.io/random"
        try:
            with urllib.request.urlopen(url, timeout=5) as response:
                data = json.loads(response.read().decode())
            return f'"{data["content"]}" — {data["author"]}'
        except Exception:
            return '"The best time to plant a tree was 20 years ago." — Chinese Proverb'

    @task()
    def fetch_day_info() -> dict:
        """What day is it and any fun facts."""
        now = datetime.now()
        day_name = now.strftime("%A")
        day_of_year = now.timetuple().tm_yday
        days_left = 365 - day_of_year
        return {
            "day_name": day_name,
            "day_of_year": day_of_year,
            "days_left": days_left,
        }

    @task()
    def create_briefing(weather: dict, quote: str, day_info: dict) -> str:
        """Combine all data into a morning briefing."""
        weather_icons = {0: "☀️", 1: "🌤", 2: "⛅", 3: "☁️", 61: "🌧"}
        icon = weather_icons.get(weather["code"], "🌈")

        briefing = f"""
╔══════════════════════════════════╗
║     🌅 GOOD MORNING BRIEFING     ║
║     {day_info['day_name']:^30} ║
╠══════════════════════════════════╣
║                                  ║
║  {icon} Weather: {weather['temp']}°C              ║
║  📅 Day {day_info['day_of_year']} of 365 ({day_info['days_left']} left)   ║
║                                  ║
║  💬 {quote[:40]}...              ║
║                                  ║
╚══════════════════════════════════╝
"""
        return briefing

    @task()
    def deliver_briefing(briefing: str):
        """Deliver the briefing (print for now, email/Slack later!)."""
        print(briefing)

    # Three parallel fetches → combine → deliver
    weather = fetch_weather()
    quote = fetch_quote()
    day_info = fetch_day_info()
    briefing = create_briefing(weather, quote, day_info)
    deliver_briefing(briefing)
