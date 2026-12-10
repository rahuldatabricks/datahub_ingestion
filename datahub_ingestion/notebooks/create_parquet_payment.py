# Databricks notebook source
from decimal import Decimal
from datetime import date

data = [
    (8001, 5001, "card", Decimal("250.50"), date(2026, 11, 2)),
    (8002, 5002, "paypal", Decimal("89.99"), date(2026, 11, 3)),
    (8003, 5003, "card", Decimal("320.00"), date(2026, 11, 4)),
    (8004, 5004, "bank_transfer", Decimal("149.25"), date(2026, 11, 5)),
    (8005, 5005, "card", Decimal("0.00"), date(2026, 11, 5)),
    (8006, 5006, "paypal", Decimal("475.75"), date(2026, 11, 6)),
    (8007, 5007, "card", Decimal("62.10"), date(2026, 11, 7)),
    (8008, 5008, "bank_transfer", Decimal("210.40"), date(2026, 11, 8)),
    (8009, 5009, "card", Decimal("530.20"), date(2026, 11, 9)),
    (8010, 5010, "paypal", Decimal("99.95"), date(2026, 11, 10))
]

schema = """
    payment_id INT,
    invoice_id INT,
    method STRING,
    amount DECIMAL(10,2),
    paid_at DATE
"""

df = spark.createDataFrame(data, schema)

base_path = "/Volumes/datahub/landing/source_files/payments"
temp_path = f"{base_path}/_temp_parquet"
final_path = f"{base_path}/payments.parquet"

dbutils.fs.mkdirs(base_path)

df.coalesce(1).write.mode("error").parquet(temp_path)

for file in dbutils.fs.ls(temp_path):
    if file.name.endswith(".parquet"):
        dbutils.fs.mv(file.path, final_path)
        break

dbutils.fs.rm(temp_path, True)

display(spark.read.parquet(final_path))