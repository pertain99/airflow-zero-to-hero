"""Chapter 14: ML Pipeline DAG — train, evaluate, deploy."""
from airflow.decorators import dag, task
from datetime import datetime

@dag(schedule="@weekly", start_date=datetime(2024, 1, 1), catchup=False, tags=["ml"])
def ml_pipeline():

    @task
    def prepare_features() -> str:
        print("📊 Preparing features from data warehouse")
        return "/tmp/features/latest.parquet"

    @task
    def train_model(features_path: str) -> dict:
        print(f"🤖 Training model on {features_path}")
        return {"model_path": "/tmp/models/v1.pkl", "accuracy": 0.95, "f1": 0.93}

    @task.branch
    def evaluate_model(metrics: dict) -> str:
        if metrics["accuracy"] >= 0.90 and metrics["f1"] >= 0.85:
            return "deploy_model"
        return "notify_failure"

    @task
    def deploy_model():
        print("🚀 Deploying model to production")

    @task
    def notify_failure():
        print("⚠️ Model below threshold, not deploying")

    features = prepare_features()
    metrics = train_model(features)
    branch = evaluate_model(metrics)
    branch >> [deploy_model(), notify_failure()]

ml_pipeline()
