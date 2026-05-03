# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "2"
# ///


# COMMAND ----------

# MAGIC %run ./base_loader

# COMMAND ----------

# MAGIC %run ../util/common

# COMMAND ----------

# MAGIC %run ./csv_loader

# COMMAND ----------

# MAGIC %run ./excel_loader

# COMMAND ----------

# MAGIC %run ./sqlserver_loader

# COMMAND ----------

# MAGIC %run ./api_json_loader

# COMMAND ----------

class LoaderFactory:
    _registry = {
        "csv":       CSVLoader,
        "excel":     ExcelLoader,
        "sqlserver": SQLServerLoader,
        "api_json":  APIJsonLoader,
        # Add new loaders here — one line only
    }

    @staticmethod
    def get_loader(spark, config: dict):
        source_type = config["source_type"].lower()
        loader_cls = LoaderFactory._registry.get(source_type)
        if loader_cls is None:
            raise ValueError(
                f"Unsupported source_type: '{source_type}'. "
                f"Registered types: {list(LoaderFactory._registry.keys())}"
            )
        return loader_cls(spark, config)