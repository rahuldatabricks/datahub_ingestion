# Databricks notebook source
result = dbutils.notebook.run(
    "./register_pipelines",
    timeout_seconds=1800,
    arguments={
        "registration_mode": "APPLY",
        "pipeline_name": "refunds_ingestion"
    }
)

print(result)