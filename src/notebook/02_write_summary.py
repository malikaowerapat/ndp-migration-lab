# Databricks notebook source

# COMMAND ----------

# 1. รับ Environment และ Target Catalog
dbutils.widgets.text("env", "stg")
dbutils.widgets.text("team_catalog", "ctl_bbpa_stg")

env = dbutils.widgets.get("env").strip().lower()
team_catalog = dbutils.widgets.get("team_catalog")

assert env in ("stg", "prd"), "Invalid environment"
assert team_catalog == f"ctl_bbpa_{env}", "Catalog mismatch"

# COMMAND ----------

# 2. กำหนด Source และ Target Table
SOURCE_TABLE = f"ctl_c360_{env}.c360_l0.customer_profile_demo"

TARGET_TABLE = f"{team_catalog}.sc_bbpa_bi.customer_region_daily"

print(f"Environment: {env}")
print(f"Source: {SOURCE_TABLE}")
print(f"Target: {TARGET_TABLE}")

# COMMAND ----------

# 3. อ่านข้อมูลเฉพาะวันที่ล่าสุด
from pyspark.sql import functions as F

latest_partition = (
    spark.table(SOURCE_TABLE)
    .agg(F.max("partition_date").alias("latest"))
    .first()["latest"]
)

assert latest_partition is not None, "Source table is empty"

df = (
    spark.table(SOURCE_TABLE)
    .filter(F.col("partition_date") == latest_partition)
)

# COMMAND ----------

# 4. Data Cleansing และ Aggregation
result = (
    df
    .withColumn(
        "region",
        F.coalesce(
            F.upper(F.trim(F.col("region"))),
            F.lit("UNKNOWN")
        )
    )
    .groupBy("partition_date", "region")
    .agg(
        F.countDistinct("customer_id").alias("customers"),
        F.sum("active_services").alias("active_services")
    )
)

display(result)

# COMMAND ----------

# 5. สร้าง Target Table หากยังไม่มี
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TARGET_TABLE} (
        partition_date DATE,
        region STRING,
        customers BIGINT,
        active_services BIGINT
    )
    USING DELTA
""")

# COMMAND ----------

# 6. เขียนข้อมูลทับเฉพาะวันที่ประมวลผล
(
    result.write
    .format("delta")
    .mode("overwrite")
    .option(
        "replaceWhere",
        f"partition_date = '{latest_partition}'"
    )
    .saveAsTable(TARGET_TABLE)
)

print(f"Write completed: {TARGET_TABLE}")
print(f"Total output rows: {result.count()}")