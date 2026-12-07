# Databricks notebook source

# COMMAND ----------

# 1. รับค่า Environment Parameter
dbutils.widgets.text("env", "stg")
env = dbutils.widgets.get("env").strip().lower()

# ตรวจสอบ Environment
assert env in ("stg", "prd"), "Invalid environment"

# COMMAND ----------

# 2. กำหนด Source Table ตาม Environment
C360_CATALOG = f"ctl_c360_{env}"

SOURCE_TABLE = f"{C360_CATALOG}.c360_l0.customer_profile_demo"

print(f"Environment: {env}")
print(f"Source Table: {SOURCE_TABLE}")

# COMMAND ----------

# 3. หาวันที่ข้อมูลล่าสุด
from pyspark.sql import functions as F

latest_partition = (
    spark.table(SOURCE_TABLE)
    .agg(F.max("partition_date").alias("latest"))
    .first()["latest"]
)

assert latest_partition is not None, "Source table is empty"

print(f"Latest Partition: {latest_partition}")

# COMMAND ----------

# 4. อ่านข้อมูลเฉพาะวันที่ล่าสุด
df = (
    spark.table(SOURCE_TABLE)
    .filter(F.col("partition_date") == latest_partition)
)

print(f"Total Rows: {df.count()}")

display(df)