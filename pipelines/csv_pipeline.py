# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "2"
# ///


# COMMAND ----------

# MAGIC %md
# MAGIC # CSV Pipeline — Bronze → Silver → Gold
# MAGIC
# MAGIC **Parameter:** `source_name` — the CSV source to process (must match a name in etl_config.yaml).
# MAGIC
# MAGIC Pass via Databricks widget (interactive) or as a job parameter (workflow).
# MAGIC
# MAGIC **Optional flags** (widget or config):
# MAGIC - `enable_quality_checks` — Y/N/config (row count, nulls, duplicates)
# MAGIC - `enable_audit_logging`  — Y/N/config (writes per-stage records to Delta audit table)

# COMMAND ----------

# MAGIC %run ../factory/loader_factory

# COMMAND ----------

# MAGIC %run ../config/config_loader

# COMMAND ----------

# MAGIC %run ../util/common

# COMMAND ----------

# MAGIC %run ../util/data_quality

# COMMAND ----------

# MAGIC %run ../util/audit_logger

# COMMAND ----------

import time
from pyspark.sql import functions as F

dbutils.widgets.text(    "source_name",           "sales_csv", "Source Name")
dbutils.widgets.dropdown("enable_quality_checks", "config", ["config", "Y", "N"], "Quality Checks")
dbutils.widgets.dropdown("enable_audit_logging",  "config", ["config", "Y", "N"], "Audit Logging")

source_name = dbutils.widgets.get("source_name")

# COMMAND ----------

config = next(
    (c for c in load_config() if c["source_name"] == source_name and c["source_type"] == "csv"),
    None
)
if config is None:
    raise ValueError(f"No active CSV source '{source_name}' found in etl_config.yaml")

bronze_path = config["bronze_path"]
silver_path = config["silver_path"]
gold_path   = config["gold_path"]

print(f"CSV Pipeline starting for: {source_name}")
print(f"  bronze → {bronze_path}")
print(f"  silver → {silver_path}")
print(f"  gold   → {gold_path}")

# COMMAND ----------

# Widget value "Y"/"N" overrides config; "config" defers to etl_config.yaml (default True).
def _flag(widget_key, config_key, default=True):
    v = dbutils.widgets.get(widget_key)
    if v == "Y": return True
    if v == "N": return False
    return config.get(config_key, default)

run_dq    = _flag("enable_quality_checks", "enable_quality_checks")
run_audit = _flag("enable_audit_logging",  "enable_audit_logging")

dq_checker   = DataQualityChecker(spark, config) if run_dq    else None
audit_logger = AuditLogger(spark, config)        if run_audit else None

print(f"  quality_checks={'ON' if run_dq else 'OFF'}  audit_logging={'ON' if run_audit else 'OFF'}")

# COMMAND ----------

def read_csv(path):
    csv_files = [f.path for f in dbutils.fs.ls(path) if f.name.endswith(".csv")]
    if not csv_files:
        raise FileNotFoundError(f"No CSV files found in {path}")
    return spark.read.format("csv").option("header", "true").option("inferSchema", "true").load(csv_files)

def write_csv(df, path):
    dbutils.fs.rm(path, recurse=True)
    df.coalesce(1).write.format("csv").option("header", "true").mode("overwrite").save(path)

# COMMAND ----------

# MAGIC %md ### Bronze — read raw file, clean, write

# COMMAND ----------

t0 = time.time()
try:
    print("[Bronze] Reading raw CSV...")
    loader    = LoaderFactory.get_loader(spark, config)
    df_raw    = loader.read()
    df_bronze = default_clean(df_raw, source_name=source_name)
    write_csv(df_bronze, bronze_path)
    dq_results = dq_checker.run_checks(df_bronze, "bronze") if run_dq else []
    rc = next((r["value"] for r in dq_results if r["check"] == "row_count"), df_bronze.count())
    if run_audit:
        audit_logger.log("bronze", rc, time.time() - t0, "SUCCESS", dq_results)
    print(f"[Bronze] Done — {rc} rows → {bronze_path}")
except Exception as e:
    if run_audit:
        audit_logger.log("bronze", 0, time.time() - t0, "FAILED", error=str(e))
    raise

# COMMAND ----------

# MAGIC %md ### Silver — business rules
# MAGIC Add a new entry to `silver_transforms` when a new CSV source is added.

# COMMAND ----------

silver_transforms = {
    "sales_csv": lambda df: (
        standardize_date(
            cast_columns(df, {"amount": "double", "quantity": "int"}),
            "order_date", "yyyy-MM-dd"
        ).filter(F.col("status") != "CANCELLED")
    ),
    # "new_csv_source": lambda df: df
}

t0 = time.time()
try:
    print("[Silver] Applying business rules...")
    df_silver = read_csv(bronze_path)
    transform = silver_transforms.get(source_name)
    if transform:
        df_silver = transform(df_silver)
    df_silver = add_audit_columns(df_silver, f"{source_name}_silver")
    write_csv(df_silver, silver_path)
    dq_results = dq_checker.run_checks(df_silver, "silver") if run_dq else []
    rc = next((r["value"] for r in dq_results if r["check"] == "row_count"), df_silver.count())
    if run_audit:
        audit_logger.log("silver", rc, time.time() - t0, "SUCCESS", dq_results)
    print(f"[Silver] Done — {rc} rows → {silver_path}")
except Exception as e:
    if run_audit:
        audit_logger.log("silver", 0, time.time() - t0, "FAILED", error=str(e))
    raise

# COMMAND ----------

# MAGIC %md ### Gold — aggregations
# MAGIC Add a new entry to `gold_models` when a new CSV source is added.

# COMMAND ----------

gold_models = {
    "sales_csv": lambda df: (
        df.groupBy("product", "category")
          .agg(
              F.sum("amount").alias("total_sales"),
              F.sum("quantity").alias("total_quantity"),
              F.count("*").alias("order_count"),
              F.round(F.avg("amount"), 2).alias("avg_order_value")
          )
    ),
    # "new_csv_source": lambda df: df.groupBy(...).agg(...)
}

t0 = time.time()
try:
    print("[Gold] Aggregating...")
    df_gold_input = read_csv(silver_path)
    gold_fn = gold_models.get(source_name)
    if gold_fn is None:
        raise ValueError(f"No gold model defined for '{source_name}'. Add one to gold_models dict above.")
    df_gold = gold_fn(df_gold_input)
    df_gold = add_audit_columns(df_gold, f"{source_name}_gold")
    write_csv(df_gold, gold_path)
    dq_results = dq_checker.run_checks(df_gold, "gold") if run_dq else []
    rc = next((r["value"] for r in dq_results if r["check"] == "row_count"), df_gold.count())
    if run_audit:
        audit_logger.log("gold", rc, time.time() - t0, "SUCCESS", dq_results)
    print(f"[Gold] Done — {rc} rows → {gold_path}")
except Exception as e:
    if run_audit:
        audit_logger.log("gold", 0, time.time() - t0, "FAILED", error=str(e))
    raise

# COMMAND ----------

print(f"\n[COMPLETE] {source_name}: bronze → silver → gold")

# COMMAND ----------

# MAGIC %sql
# MAGIC  select * from audit.pipeline_runs 