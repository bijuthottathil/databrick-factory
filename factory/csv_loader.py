# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "2"
# ///
# MAGIC %run ./base_loader

# COMMAND ----------

# MAGIC %run ../util/common

# COMMAND ----------




# BaseLoader and default_clean are in scope via loader_factory's %run chain



class CSVLoader(BaseLoader):

    def read(self):
        return (
            self.spark.read
            .format("csv")
            .option("header", "true")
            .option("inferSchema", "true")
            .load(self.config["file_path"])
        )

    def pre_process(self, df):
        """
        Default clean via common utility.
        Override in a subclass to add source-specific transforms or aggregations.
        """
        return default_clean(df, source_name=self.config["source_name"])

    def _write(self, df):
        output_path = self.config["bronze_path"]
        (
            df.coalesce(1)
            .write
            .format("csv")
            .option("header", "true")
            .mode("overwrite")
            .save(output_path)
        )
        print(f"[CSV] Written to {output_path} — {df.count()} rows")