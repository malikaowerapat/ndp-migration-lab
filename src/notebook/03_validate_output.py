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

# 3. หาวันที่ข้อมูลล่าสุด
from pyspark.sql import functions as F

latest_partition = (
    spark.table(SOURCE_TABLE)
    .agg(F.max("partition_date").alias("latest"))
    .first()["latest"]
)

assert latest_partition is not None, "Source table is empty"

# อ่านข้อมูล Source
source = (
    spark.table(SOURCE_TABLE)
    .filter(F.col("partition_date") == latest_partition)
)

# อ่านข้อมูล Target
target = (
    spark.table(TARGET_TABLE)
    .filter(F.col("partition_date") == latest_partition)
)

# COMMAND ----------

# 4. ตรวจสอบจำนวนลูกค้า
source_customers = source.select("customer_id").distinct().count()

target_customers = (
    target.agg(F.sum("customers")).first()[0]
)

print(f"Source Customers: {source_customers}")
print(f"Target Customers: {target_customers}")

assert source_customers == target_customers, "Customer count mismatch"

# COMMAND ----------

# 5. ตรวจสอบจำนวน Services
source_services = (
    source.agg(F.sum("active_services")).first()[0]
)

target_services = (
    target.agg(F.sum("active_services")).first()[0]
)

print(f"Source Services: {source_services}")
print(f"Target Services: {target_services}")

assert source_services == target_services, "Services mismatch"

# COMMAND ----------

# 6. ตรวจสอบ Duplicate ใน Target Table
duplicate_count = (
    target
    .groupBy("partition_date", "region")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

assert duplicate_count == 0, "Duplicate records found"

# COMMAND ----------

# 7. ตรวจสอบผลลัพธ์แยกตาม Region
expected = spark.sql(f"""
    SELECT
        partition_date,
        COALESCE(UPPER(TRIM(region)), 'UNKNOWN') AS region,
        COUNT(DISTINCT customer_id) AS customers,
        SUM(active_services) AS active_services
    FROM {SOURCE_TABLE}
    WHERE partition_date = '{latest_partition}'
    GROUP BY
        partition_date,
        COALESCE(UPPER(TRIM(region)), 'UNKNOWN')
""")

actual = target.select(
    "partition_date",
    "region",
    "customers",
    "active_services"
)

assert expected.exceptAll(actual).count() == 0, "Missing or incorrect records"
assert actual.exceptAll(expected).count() == 0, "Unexpected records"

# COMMAND ----------

# 8. แสดงผลการตรวจสอบ
print("================================")
print(f"Environment: {env}")
print(f"Partition: {latest_partition}")
print(f"Customers: {target_customers}")
print(f"Services: {target_services}")
print(f"Duplicate: {duplicate_count}")
print("Validation Status: PASS")
print("================================")

display(target)