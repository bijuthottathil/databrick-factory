# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "2"
# ///
# Databricks notebook source
# MAGIC %md
# MAGIC ## BaseLoader — Abstract base for all source loaders


class BaseLoader:
    def __init__(self, spark, config: dict):
        self.spark = spark
        self.config = config

    def read(self):
        raise NotImplementedError("Each loader must implement read()")

    # ── Optional hooks — override in any loader that needs them ──────────────

    def validate(self, df) -> bool:
        """Return False to abort write. Default: always pass."""
        return True

    def pre_process(self, df):
        """Clean or aggregate df before write. Default: pass-through."""
        return df

    def post_process(self, df):
        """Run after write (e.g. logging, alerts). Default: no-op."""
        pass

    # ── Internal write — override in subclasses to change output format ───────

    def _write(self, df):
        """Default: write to Delta table. CSV/Excel loaders override this."""
        target = self.config["target_table"]
        (
            df.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(target)
        )
        print(f"[Delta] Written to {target} — {df.count()} rows")

    # ─────────────────────────────────────────────────────────────────────────

    def write_bronze(self, df):
        """Hook chain: pre_process → validate → _write → post_process."""
        df = self.pre_process(df)
        if not self.validate(df):
            label = self.config.get("target_table") or self.config.get("output_path")
            raise ValueError(f"Validation failed for {label}")
        self._write(df)
        self.post_process(df)
