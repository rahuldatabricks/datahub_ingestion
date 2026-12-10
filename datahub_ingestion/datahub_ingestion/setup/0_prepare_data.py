# Databricks notebook source
#define directory 
import os
CATALOG_NAME = "datahub"
SOURCE_DIRECTORY = (
    f"/Volumes/{CATALOG_NAME}/landing/"
    "source_files/customer"
)
os.makedirs(
    SOURCE_DIRECTORY,
    exist_ok=True
)
print(f"Source directory: {SOURCE_DIRECTORY}")

customer_data = """customer_id,customer_name,city,amount
101,John,Toronto,500
102,David,Calgary,700
102,David,Calgary,700
,Alex,Vancouver,300
103,Peter,toronto,200
104,James,Calgary,900
105,Robert,Edmonton,invalid
"""

file_path = f"{SOURCE_DIRECTORY}/customer.csv"

with open(file_path, "w", encoding="utf-8") as file:
    file.write(customer_data)

print(f"File created successfully: {file_path}")

files = dbutils.fs.ls(SOURCE_DIRECTORY)

for file in files:
    print(f"File name: {file.name}")
    print(f"File path: {file.path}")
    print(f"File size: {file.size} bytes")

'''df = (
    spark.read
    .format("csv")
    .option("header", "true")
    .option("inferSchema", "false")
    .load(file_path)
)

display(df)'''

#df.printSchema()
#print(f"Source record count: {df.count()}")