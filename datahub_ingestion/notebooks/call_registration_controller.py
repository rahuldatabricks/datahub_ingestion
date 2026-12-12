# Databricks notebook source
import json

result = dbutils.notebook.run(
    "./register_pipelines",
    timeout_seconds=1800,
    arguments={
        "registration_mode": "APPLY",
        "pipeline_name": "customer_kafka_ingestion"
    }
)

print(json.dumps(json.loads(result), indent=4))