# Databricks notebook source


# COMMAND ----------

# MAGIC %md
# MAGIC # API Pipeline — Bronze → Silver → Gold
# MAGIC
# MAGIC **Parameter:** `source_name` — the API JSON source to process (must match a name in etl_config.yaml).
# MAGIC
# MAGIC Pass via Databricks widget (interactive) or as a job parameter (workflow).
# MAGIC
# MAGIC - **Bronze**: Fetches JSON from the configured API endpoint, flattens nested structure, writes as CSV.
# MAGIC - **Silver**: Type-casts columns and applies source-specific business rules.
# MAGIC - **Gold**: Produces a clean reporting view (select key columns; update per source schema).

# COMMAND ----------

# MAGIC %run ../factory/loader_factory

# COMMAND ----------

# MAGIC %run ../config/config_loader

# COMMAND ----------

# MAGIC %run ../util/common

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("source_name", "weather_api", "Source Name")
source_name = dbutils.widgets.get("source_name")

# COMMAND ----------

config = next(
    (c for c in load_config() if c["source_name"] == source_name and c["source_type"] == "api_json"),
    None
)
if config is None:
    raise ValueError(f"No active API JSON source '{source_name}' found in etl_config.yaml")

bronze_path = config["bronze_path"]
silver_path = config["silver_path"]
gold_path   = config["gold_path"]

print(f"API Pipeline starting for: {source_name}")
print(f"  bronze → {bronze_path}")
print(f"  silver → {silver_path}")
print(f"  gold   → {gold_path}")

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

# MAGIC %md ### Bronze — fetch API JSON, flatten, convert to CSV

# COMMAND ----------

print("[Bronze] Fetching API JSON and converting to CSV...")
loader = LoaderFactory.get_loader(spark, config)
df_raw = loader.read()
loader.write_bronze(df_raw)
print(f"[Bronze] Done → {bronze_path}")

# COMMAND ----------

# MAGIC %md ### Silver — business rules
# MAGIC Column names are the flattened OpenWeatherMap JSON fields (nested keys joined by `_`).
# MAGIC The `weather` array is kept as a JSON string in bronze and parsed here with `get_json_object`.
# MAGIC Update `silver_transforms` when adding a new API source.

# COMMAND ----------

silver_transforms = {
    # OpenWeatherMap /data/2.5/weather response flattened column names:
    #   coord_lon/lat, main_temp/feels_like/temp_min/temp_max/pressure/humidity/sea_level/grnd_level,
    #   visibility, wind_speed/deg/gust, clouds_all, dt (unix), sys_sunrise/sunset (unix),
    #   weather (JSON string of array), name (city), sys_country, timezone, id, cod
    "weather_api": lambda df: (
        cast_columns(df, {
            "coord_lon":       "double",
            "coord_lat":       "double",
            "main_temp":       "double",
            "main_feels_like": "double",
            "main_temp_min":   "double",
            "main_temp_max":   "double",
            "main_pressure":   "int",
            "main_humidity":   "int",
            "main_sea_level":  "int",
            "main_grnd_level": "int",
            "visibility":      "int",
            "wind_speed":      "double",
            "wind_deg":        "int",
            "wind_gust":       "double",
            "clouds_all":      "int",
            "dt":              "long",
            "sys_sunrise":     "long",
            "sys_sunset":      "long",
            "timezone":        "int",
        })
        .withColumn("observed_at", F.from_unixtime(F.col("dt")))
        .withColumn("sunrise_at",  F.from_unixtime(F.col("sys_sunrise")))
        .withColumn("sunset_at",   F.from_unixtime(F.col("sys_sunset")))
        # Parse the first element of the weather array JSON string
        .withColumn("weather_main",        F.get_json_object(F.col("weather"), "$[0].main"))
        .withColumn("weather_description", F.get_json_object(F.col("weather"), "$[0].description"))
        .withColumn("weather_icon",        F.get_json_object(F.col("weather"), "$[0].icon"))
    ),
    # "new_api_source": lambda df: df
}

print("[Silver] Applying business rules...")
df_silver = read_csv(bronze_path)
transform = silver_transforms.get(source_name)
if transform:
    df_silver = transform(df_silver)
df_silver = add_audit_columns(df_silver, f"{source_name}_silver")
write_csv(df_silver, silver_path)
print(f"[Silver] Done — {df_silver.count()} rows → {silver_path}")

# COMMAND ----------

# MAGIC %md ### Gold — reporting view
# MAGIC Weather observations are point-in-time snapshots (no row aggregation).
# MAGIC Gold selects and renames the key reporting columns from the silver layer.

# COMMAND ----------

gold_models = {
    "weather_api": lambda df: df.select(
        F.col("name").alias("city"),
        F.col("sys_country").alias("country"),
        F.col("coord_lat").alias("latitude"),
        F.col("coord_lon").alias("longitude"),
        F.col("weather_main").alias("condition"),
        F.col("weather_description").alias("condition_detail"),
        F.col("main_temp").alias("temp_f"),
        F.col("main_feels_like").alias("feels_like_f"),
        F.col("main_temp_min").alias("temp_min_f"),
        F.col("main_temp_max").alias("temp_max_f"),
        F.col("main_humidity").alias("humidity_pct"),
        F.col("main_pressure").alias("pressure_hpa"),
        F.col("wind_speed").alias("wind_speed_mph"),
        F.col("wind_deg").alias("wind_direction_deg"),
        F.col("clouds_all").alias("cloud_coverage_pct"),
        F.col("visibility").alias("visibility_m"),
        F.col("observed_at"),
        F.col("sunrise_at"),
        F.col("sunset_at"),
    ),
    # "new_api_source": lambda df: df.select(...)
}

print("[Gold] Creating reporting view...")
df_gold_input = read_csv(silver_path)
gold_fn = gold_models.get(source_name)
if gold_fn is None:
    raise ValueError(f"No gold model defined for '{source_name}'. Add one to gold_models dict above.")
df_gold = gold_fn(df_gold_input)
df_gold = add_audit_columns(df_gold, f"{source_name}_gold")
write_csv(df_gold, gold_path)
print(f"[Gold] Done — {df_gold.count()} rows → {gold_path}")

# COMMAND ----------

print(f"\n[COMPLETE] {source_name}: bronze → silver → gold")