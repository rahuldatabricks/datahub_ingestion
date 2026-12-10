# Databricks notebook source
# consider this as project in GCP
CATALOG_NAME = "datahub"

#Schema like dataset in bigquery
SCHEMAS = [
    "landing",
    "bronze",
    "silver",
    "audit",
    "quarantine"
]

#Volumes like bucket in GCP .
VOLUMES = [
    "source_files",
    "config_files",
    "archive_files",
    "checkpoints",
    "rejected_files"
]

print("Environment variables initialized")

# create catalog
spark.sql(f"""
    CREATE CATALOG IF NOT EXISTS {CATALOG_NAME}
""")

print(f"Catalog ready: {CATALOG_NAME}")

#create schemas
for schema in SCHEMAS:

    spark.sql(f"""
        CREATE SCHEMA IF NOT EXISTS
        {CATALOG_NAME}.{schema}
    """)

    print(f"Schema ready: {CATALOG_NAME}.{schema}")

#create managed volumes

for volume in VOLUMES:

    spark.sql(f"""
        CREATE VOLUME IF NOT EXISTS
        {CATALOG_NAME}.landing.{volume}
    """)

    print(
        f"Volume ready: "
        f"{CATALOG_NAME}.landing.{volume}"
    )

#verify resources

print("Available schemas:")

spark.sql(f"""
    SHOW SCHEMAS IN {CATALOG_NAME}
""").show(truncate=False)


print("Available volumes:")

spark.sql(f"""
    SHOW VOLUMES IN {CATALOG_NAME}.landing
""").show(truncate=False)