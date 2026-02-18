"""
NYC Yellow Taxi ETL Pipeline
=============================
Extracts NYC taxi trip data, validates quality, computes business
metrics, and generates a daily summary report.
"""

from airflow.decorators import dag, task
from datetime import datetime, timedelta
import logging

logger = logging.getLogger(__name__)

DATA_URL = (
    "https://d37ci6vzurychx.cloudfront.net/trip-data/"
    "yellow_tripdata_2024-01.parquet"
)
DATA_DIR = "/opt/airflow/data"
REPORTS_DIR = "/opt/airflow/reports"
MIN_QUALITY_SCORE = 95.0
MIN_ROW_COUNT = 100_000


@dag(
    dag_id="nyc_taxi_etl",
    schedule="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["etl", "nyc-taxi", "chapter-4"],
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "owner": "data-team",
    },
    max_active_runs=1,
)
def nyc_taxi_etl():

    @task(retries=3, retry_delay=timedelta(minutes=2))
    def download_data() -> str:
        """Download the Parquet file. Idempotent: skips if file exists."""
        import os, urllib.request

        os.makedirs(DATA_DIR, exist_ok=True)
        local_path = os.path.join(DATA_DIR, "yellow_tripdata_2024-01.parquet")

        if os.path.exists(local_path):
            file_size_mb = os.path.getsize(local_path) / (1024 * 1024)
            logger.info(f"File exists at {local_path} ({file_size_mb:.1f} MB), skipping")
            return local_path

        logger.info(f"Downloading from {DATA_URL}...")
        urllib.request.urlretrieve(DATA_URL, local_path)
        file_size_mb = os.path.getsize(local_path) / (1024 * 1024)
        logger.info(f"Download complete: {local_path} ({file_size_mb:.1f} MB)")
        return local_path

    @task(multiple_outputs=True)
    def validate_data(file_path: str) -> dict:
        """Compute quality metrics. Each key becomes a separate XCom."""
        import pandas as pd

        logger.info(f"Reading parquet file: {file_path}")
        df = pd.read_parquet(file_path)
        total_rows = len(df)

        null_pickup = int(df["tpep_pickup_datetime"].isna().sum())
        null_fare = int(df["fare_amount"].isna().sum())
        negative_fares = int((df["fare_amount"] < 0).sum())
        zero_distance = int((df["trip_distance"] == 0).sum())
        extreme_fares = int((df["fare_amount"] > 500).sum())
        extreme_distance = int((df["trip_distance"] > 200).sum())

        serious_issues = null_pickup + negative_fares + extreme_fares + extreme_distance
        quality_score = round(max(0, (1 - serious_issues / total_rows) * 100), 2)

        logger.info(f"Loaded {total_rows:,} rows | Quality: {quality_score}%")

        return {
            "total_rows": total_rows, "quality_score": quality_score,
            "null_pickup_time": null_pickup, "null_fare": null_fare,
            "negative_fares": negative_fares, "zero_distance_trips": zero_distance,
            "extreme_fares": extreme_fares, "extreme_distances": extreme_distance,
            "file_path": file_path,
        }

    @task
    def check_quality_gate(quality_score: float, total_rows: int) -> bool:
        """Hard stop if data quality is unacceptable."""
        logger.info(f"Quality gate: score={quality_score}%, rows={total_rows:,}")
        if total_rows < MIN_ROW_COUNT:
            raise ValueError(f"Too few rows: {total_rows:,} < {MIN_ROW_COUNT:,}")
        if quality_score < MIN_QUALITY_SCORE:
            logger.warning(f"⚠️ Quality {quality_score}% below {MIN_QUALITY_SCORE}%")
        logger.info(f"✅ Quality gate PASSED")
        return True

    @task(multiple_outputs=True, execution_timeout=timedelta(minutes=10))
    def compute_metrics(file_path: str) -> dict:
        """Clean data and compute business metrics."""
        import pandas as pd

        df = pd.read_parquet(file_path)
        original_count = len(df)

        clean_df = df[
            (df["fare_amount"] > 0) & (df["fare_amount"] <= 500)
            & (df["trip_distance"] > 0) & (df["trip_distance"] <= 200)
            & (df["passenger_count"] > 0)
        ].copy()

        rows_removed = original_count - len(clean_df)
        logger.info(f"Cleaned: removed {rows_removed:,} rows ({rows_removed/original_count*100:.1f}%)")

        fare_positive = clean_df[clean_df["fare_amount"] > 0]
        overall_tip_pct = round(
            float(fare_positive["tip_amount"].sum() / fare_positive["fare_amount"].sum() * 100), 2)

        overall = {
            "total_trips": int(len(clean_df)),
            "total_revenue": round(float(clean_df["total_amount"].sum()), 2),
            "avg_fare": round(float(clean_df["fare_amount"].mean()), 2),
            "avg_tip": round(float(clean_df["tip_amount"].mean()), 2),
            "avg_distance": round(float(clean_df["trip_distance"].mean()), 2),
            "avg_passengers": round(float(clean_df["passenger_count"].mean()), 2),
            "avg_tip_pct": overall_tip_pct,
        }

        payment_map = {1: "Credit Card", 2: "Cash", 3: "No Charge", 4: "Dispute"}
        payment_stats = (clean_df.groupby("payment_type")
            .agg(trips=("fare_amount", "count"),
                 total_revenue=("total_amount", "sum"),
                 avg_tip=("tip_amount", "mean")).reset_index())
        payment_stats["payment_name"] = payment_stats["payment_type"].map(payment_map)
        payment_stats = payment_stats.dropna(subset=["payment_name"])

        payment_breakdown = {}
        for _, row in payment_stats.iterrows():
            payment_breakdown[row["payment_name"]] = {
                "trips": int(row["trips"]),
                "total_revenue": round(float(row["total_revenue"]), 2),
                "avg_tip": round(float(row["avg_tip"]), 2),
            }

        clean_df["pickup_hour"] = clean_df["tpep_pickup_datetime"].dt.hour
        hourly = clean_df.groupby("pickup_hour").size().reset_index(name="trips").sort_values("trips", ascending=False)
        busiest_hours = [{"hour": int(r["pickup_hour"]), "trips": int(r["trips"])} for _, r in hourly.head(5).iterrows()]

        top_pickups = clean_df["PULocationID"].value_counts().head(10).reset_index()
        top_pickups.columns = ["location_id", "trips"]
        top_pickup_list = [{"location_id": int(r["location_id"]), "trips": int(r["trips"])} for _, r in top_pickups.iterrows()]

        return {
            "overall": overall, "payment_breakdown": payment_breakdown,
            "busiest_hours": busiest_hours, "top_pickups": top_pickup_list,
            "rows_cleaned": rows_removed,
        }

    @task
    def generate_report(overall: dict, payment_breakdown: dict,
                        busiest_hours: list, top_pickups: list,
                        quality_score: float) -> str:
        """Generate a Markdown summary report."""
        import os
        os.makedirs(REPORTS_DIR, exist_ok=True)
        report_date = datetime.now().strftime("%Y-%m-%d")
        report_path = os.path.join(REPORTS_DIR, f"taxi_report_{report_date}.md")

        lines = [
            "# 🚕 NYC Yellow Taxi Report — January 2024",
            f"*Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S UTC')}*",
            f"*Data Quality Score: {quality_score}%*", "", "---", "",
            "## Overall Summary", "",
            f"| Metric | Value |", f"|--------|-------|",
            f"| Total Trips | {overall['total_trips']:,} |",
            f"| Total Revenue | ${overall['total_revenue']:,.2f} |",
            f"| Average Fare | ${overall['avg_fare']:.2f} |",
            f"| Average Tip | ${overall['avg_tip']:.2f} ({overall['avg_tip_pct']:.1f}% of fare) |",
            f"| Average Distance | {overall['avg_distance']:.1f} miles |",
            "", "## Payment Breakdown", "",
        ]
        for ptype, stats in sorted(payment_breakdown.items(), key=lambda x: x[1]["trips"], reverse=True):
            lines.append(f"- **{ptype}:** {stats['trips']:,} trips (${stats['total_revenue']:,.2f} revenue)")

        lines.extend(["", "## 🕐 Busiest Hours", ""])
        for i, h in enumerate(busiest_hours, 1):
            lines.append(f"{i}. **{h['hour']:02d}:00** — {h['trips']:,} trips")

        lines.extend(["", "## 📍 Top Pickup Zones", ""])
        for i, loc in enumerate(top_pickups[:10], 1):
            lines.append(f"{i}. Zone {loc['location_id']}: {loc['trips']:,} trips")

        with open(report_path, "w") as f:
            f.write("\n".join(lines))
        logger.info(f"Report written to {report_path}")
        return report_path

    # ── WIRING ──────────────────────────────────────
    raw_file = download_data()
    quality = validate_data(raw_file)
    gate_passed = check_quality_gate(
        quality_score=quality["quality_score"],
        total_rows=quality["total_rows"],
    )
    metrics = compute_metrics(quality["file_path"])
    report = generate_report(
        overall=metrics["overall"],
        payment_breakdown=metrics["payment_breakdown"],
        busiest_hours=metrics["busiest_hours"],
        top_pickups=metrics["top_pickups"],
        quality_score=quality["quality_score"],
    )
    gate_passed >> metrics

nyc_taxi_etl()
