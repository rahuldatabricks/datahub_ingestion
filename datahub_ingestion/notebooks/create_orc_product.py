# Databricks notebook source
from decimal import Decimal

# Product source data
data = [
    (901, "Laptop Pro 15", "electronics", Decimal("1299.99"), True),
    (902, "Wireless Mouse", "electronics", Decimal("29.99"), True),
    (903, "Desk Lamp", "furniture", Decimal("49.50"), False),
    (904, "Office Chair", "furniture", Decimal("199.00"), True),
    (905, "USB-C Cable", "electronics", Decimal("12.99"), True),
    (906, "Notebook Pack", "stationery", Decimal("15.75"), True),
    (907, "Monitor 27in", "electronics", Decimal("349.90"), False),
    (908, "Keyboard Mini", "electronics", Decimal("75.25"), True)
]

# Define source schema
schema = """
    product_id INT,
    product_name STRING,
    category STRING,
    price DECIMAL(10,2),
    in_stock BOOLEAN
"""

# Create Spark DataFrame
df = spark.createDataFrame(data, schema)

# Define file paths
base_path = "/Volumes/datahub/landing/source_files/products"
temp_path = f"{base_path}/_temp_orc"
final_path = f"{base_path}/products.orc"

# Create source directory
dbutils.fs.mkdirs(base_path)

# Write data in ORC format
df.coalesce(1).write.mode("error").orc(temp_path)

# Move generated ORC file to final location
for file in dbutils.fs.ls(temp_path):
    if file.name.endswith(".orc"):
        if not dbutils.fs.mv(file.path, final_path):
            raise RuntimeError("ORC file move failed")
        break
else:
    raise RuntimeError("ORC file not generated")

# Remove temporary directory
dbutils.fs.rm(temp_path, True)

# Verify generated ORC file
print(f"ORC file created: {final_path}")

result_df = spark.read.orc(final_path)

print(f"Total records: {result_df.count()}")

result_df.printSchema()

display(result_df)