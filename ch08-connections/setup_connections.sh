#!/bin/bash
# Chapter 8: Setting up connections and variables

# Postgres connection
airflow connections add 'shopmess_warehouse' \
    --conn-type 'postgres' \
    --conn-host 'warehouse.shopmess.internal' \
    --conn-port 5432 \
    --conn-login 'etl_service_account' \
    --conn-password 'rotate-me-every-90-days' \
    --conn-schema 'analytics' \
    --conn-description 'ShopMess analytics warehouse - production'

# AWS connection
airflow connections add 'shopmess_s3' \
    --conn-type 'aws' \
    --conn-extra '{"aws_access_key_id": "AKIA...", "aws_secret_access_key": "wJal...", "region_name": "us-west-2"}'

# Slack webhook
airflow connections add 'shopmess_slack' \
    --conn-type 'http' \
    --conn-host 'https://hooks.slack.com' \
    --conn-password '/services/T00000000/B00000000/XXXXXXXXXXXXXXXXXXXXXXXX'

# Variables
airflow variables set shopmess_config '{
    "clean_threshold": 0.9,
    "fixable_threshold": 0.5,
    "alert_channel": "#data-quality",
    "quarantine_bucket": "s3://shopmess-quarantine/",
    "max_order_amount": 50000,
    "valid_currencies": ["USD", "EUR", "GBP", "CAD"]
}' --serialize-json

echo "✅ All connections and variables created!"
