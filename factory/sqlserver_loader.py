# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "2"
# ///
# MAGIC %run ../util/common

# COMMAND ----------

# MAGIC %run ./base_loader

# COMMAND ----------

# BaseLoader and default_clean are in scope via loader_factory's %run chain
from pyspark.sql import functions as F


class SQLServerLoader(BaseLoader):

    def read(self):
        cfg = self.config
        return (
            self.spark.read
            .format("jdbc")
            .option("url", cfg["jdbc_url"])
            .option("dbtable", f"({cfg['query']}) AS t")
            .option("user", dbutils.secrets.get(cfg["secret_scope"], "sql_user"))
            .option("password", dbutils.secrets.get(cfg["secret_scope"], "sql_password"))
            .option("driver", "com.microsoft.sqlserver.jdbc.SQLServerDriver")
            .load()
        )

    def validate(self, df) -> bool:
        if df.count() == 0:
            print(f"[WARN] {self.config['source_name']} returned 0 rows — skipping write.")
            return False
        return True

    def pre_process(self, df):
        df = default_clean(df, source_name=self.config["source_name"])
        return df.withColumn("_source_jdbc_url", F.lit(self.config["jdbc_url"]))

    def post_process(self, df):
        print(f"[Audit] {self.config['source_name']} ingested {df.count()} rows from SQL Server.")