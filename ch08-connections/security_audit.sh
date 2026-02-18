#!/bin/bash
# Chapter 8: Security audit — scan for hardcoded credentials
echo "=== Scanning for hardcoded credentials ==="

grep -rn "password" dags/*.py --include="*.py" || echo "No 'password' found"
grep -rn "secret" dags/*.py --include="*.py" || echo "No 'secret' found"
grep -rn "api_key\|apikey\|api-key" dags/*.py --include="*.py" || echo "No API keys found"
grep -rn "AKIA" dags/*.py --include="*.py" || echo "No AWS keys found"

echo ""
echo "=== Checking Fernet key ==="
airflow config get-value core fernet_key

echo ""
echo "=== Checking expose_config ==="
airflow config get-value webserver expose_config
