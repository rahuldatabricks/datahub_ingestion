# Databricks notebook source
import json

result = dbutils.notebook.run(
    "./run_bronze_pipeline",
    timeout_seconds=3600,
    arguments={
        "environment_config": "environment.yaml",
        "pipeline_config": "customer_ingestion.yaml"
    }
)

print(json.dumps(json.loads(result), indent=4))