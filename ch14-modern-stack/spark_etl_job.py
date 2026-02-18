"""Chapter 14: Spark ETL job submitted via SparkSubmitOperator."""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import sys

def main(input_path: str, output_path: str, date: str):
    spark = SparkSession.builder.appName(f"EventAgg_{date}").getOrCreate()
    events = spark.read.parquet(input_path).filter(F.col("event_date") == date)
    daily_agg = (events.groupBy("user_id", "event_type")
                 .agg(F.count("*").alias("event_count"),
                      F.sum("value").alias("total_value"),
                      F.min("timestamp").alias("first_event"),
                      F.max("timestamp").alias("last_event")))
    daily_agg.write.mode("overwrite").partitionBy("event_type").parquet(output_path)
    print(f"✅ Wrote {daily_agg.count()} aggregated records to {output_path}")
    spark.stop()

if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2], sys.argv[3])
