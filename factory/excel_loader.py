# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "2"
# ///
# MAGIC %run ../util/common

# COMMAND ----------

# MAGIC %run ./base_loader

# COMMAND ----------

# DBTITLE 1,ExcelLoader (pandas-based for serverless)
# Databricks notebook source
# BaseLoader and default_clean are in scope via loader_factory's %run chain
import pandas as pd


class ExcelLoader(BaseLoader):

    def read(self):
        sheet = self.config.get("sheet_name", "Sheet1")
        df_pd = pd.read_excel(self.config["file_path"], sheet_name=sheet, engine="openpyxl")
        return self.spark.createDataFrame(df_pd)

    def pre_process(self, df):
        return default_clean(df, source_name=self.config["source_name"])

    def _write(self, df):
        import io
        output_path = self.config["bronze_path"]
        sheet = self.config.get("sheet_name", "Sheet1")
        try:
            dbutils.fs.rm(f"{output_path}/data.xlsx", recurse=True)
        except Exception:
            pass
        buf = io.BytesIO()
        df.toPandas().to_excel(buf, sheet_name=sheet, index=False, engine="openpyxl")
        buf.seek(0)
        with open(f"{output_path}/data.xlsx", "wb") as f:
            f.write(buf.getvalue())
        print(f"[Excel] Written to {output_path}/data.xlsx — {df.count()} rows")
