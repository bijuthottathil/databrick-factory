# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # Excel Pipeline — Bronze → Silver → Gold
# MAGIC
# MAGIC **Parameter:** `source_name` — the Excel source to process (must match a name in etl_config.yaml).
# MAGIC
# MAGIC Pass via Databricks widget (interactive) or as a job parameter (workflow).
# MAGIC
# MAGIC **Dependencies:** `pandas` and `openpyxl` — both pre-installed on Databricks runtimes.
# MAGIC Intermediate bronze/silver/gold data is stored as Excel. Only the source file is also Excel.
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

import io
import time
import pandas as pd
from pyspark.sql import functions as F

dbutils.widgets.text(    "source_name",           "products_excel", "Source Name")
dbutils.widgets.dropdown("enable_quality_checks", "config", ["config", "Y", "N"], "Quality Checks")
dbutils.widgets.dropdown("enable_audit_logging",  "config", ["config", "Y", "N"], "Audit Logging")

source_name = dbutils.widgets.get("source_name")

# COMMAND ----------

config = next(
    (c for c in load_config() if c["source_name"] == source_name and c["source_type"] == "excel"),
    None
)
if config is None:
    raise ValueError(f"No active Excel source '{source_name}' found in etl_config.yaml")

bronze_path = config["bronze_path"]
silver_path = config["silver_path"]
gold_path   = config["gold_path"]
sheet_name  = config.get("sheet_name", "Sheet1")

print(f"Excel Pipeline starting for: {source_name}")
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

def read_excel(path):
    return spark.createDataFrame(
        pd.read_excel(f"{path}/data.xlsx", sheet_name=sheet_name, engine="openpyxl")
    )

def write_excel(df, path):
    try:
        dbutils.fs.rm(f"{path}/data.xlsx", recurse=True)
    except Exception:
        pass
    buf = io.BytesIO()
    df.toPandas().to_excel(buf, sheet_name=sheet_name, index=False, engine="openpyxl")
    buf.seek(0)
    with open(f"{path}/data.xlsx", "wb") as f:
        f.write(buf.getvalue())

# COMMAND ----------

# MAGIC %md ### Bronze — read raw Excel, clean, write

# COMMAND ----------

t0 = time.time()
try:
    print("[Bronze] Reading raw Excel...")
    loader    = LoaderFactory.get_loader(spark, config)
    df_raw    = loader.read()
    df_bronze = default_clean(df_raw, source_name=source_name)
    write_excel(df_bronze, bronze_path)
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
# MAGIC Add a new entry to `silver_transforms` when a new Excel source is added.

# COMMAND ----------

silver_transforms = {
    "products_excel": lambda df: (
        cast_columns(df, {
            "unit_price":    "double",
            "stock_qty":     "int",
            "reorder_level": "int"
        }).filter(F.col("stock_qty") > 0)
    ),
    # "new_excel_source": lambda df: df
}

t0 = time.time()
try:
    print("[Silver] Applying business rules...")
    df_silver = read_excel(bronze_path)
    transform = silver_transforms.get(source_name)
    if transform:
        df_silver = transform(df_silver)
    df_silver = add_audit_columns(df_silver, f"{source_name}_silver")
    write_excel(df_silver, silver_path)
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
# MAGIC Add a new entry to `gold_models` when a new Excel source is added.

# COMMAND ----------

gold_models = {
    "products_excel": lambda df: (
        df.groupBy("category", "supplier")
          .agg(
              F.count("*").alias("product_count"),
              F.round(F.avg("unit_price"), 2).alias("avg_price"),
              F.sum("stock_qty").alias("total_stock"),
              F.min("unit_price").alias("min_price"),
              F.max("unit_price").alias("max_price")
          )
    ),
    # "new_excel_source": lambda df: df.groupBy(...).agg(...)
}

t0 = time.time()
try:
    print("[Gold] Aggregating...")
    df_gold_input = read_excel(silver_path)
    gold_fn = gold_models.get(source_name)
    if gold_fn is None:
        raise ValueError(f"No gold model defined for '{source_name}'. Add one to gold_models dict above.")
    df_gold = gold_fn(df_gold_input)
    df_gold = add_audit_columns(df_gold, f"{source_name}_gold")
    write_excel(df_gold, gold_path)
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
