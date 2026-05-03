# Databricks notebook source
import uuid
import json
from datetime import datetime, timezone
from pyspark.sql.types import (
    StructType, StructField,
    StringType, LongType, DoubleType, TimestampType,
)


class AuditLogger:
    """
    Writes per-stage audit records to a Delta table.

    Config keys (all optional):
      audit_table  str  — fully-qualified Delta table name (default: audit.pipeline_runs)

    The table and its parent schema are created automatically on first use.
    Each AuditLogger instance shares a single run_id across all stages of one pipeline run.
    """

    DEFAULT_TABLE = "audit.pipeline_runs"

    _SCHEMA = StructType([
        StructField("run_id",           StringType(),    False),
        StructField("source_name",      StringType(),    False),
        StructField("source_type",      StringType(),    True),
        StructField("stage",            StringType(),    False),
        StructField("row_count",        LongType(),      True),
        StructField("duration_seconds", DoubleType(),    True),
        StructField("status",           StringType(),    False),
        StructField("error_message",    StringType(),    True),
        StructField("quality_results",  StringType(),    True),
        StructField("logged_at",        TimestampType(), True),
    ])

    def __init__(self, spark, config: dict):
        self.spark       = spark
        self.config      = config
        self.table       = config.get("audit_table", self.DEFAULT_TABLE)
        self.source_name = config["source_name"]
        self.source_type = config.get("source_type", "")
        self.run_id      = str(uuid.uuid4())
        self._ensure_table()

    def log(self, stage: str, row_count: int, duration_secs: float, status: str,
            quality_results: list = None, error: str = None):
        row = [(
            self.run_id,
            self.source_name,
            self.source_type,
            stage,
            int(row_count),
            round(float(duration_secs), 2),
            status,
            error or "",
            json.dumps(quality_results or []),
            datetime.now(timezone.utc),
        )]
        (
            self.spark.createDataFrame(row, schema=self._SCHEMA)
                 .write
                 .format("delta")
                 .mode("append")
                 .option("mergeSchema", "true")
                 .saveAsTable(self.table)
        )
        print(f"  [Audit][{stage}] {status}  ({row_count} rows, {duration_secs:.1f}s) → {self.table}")

    def _ensure_table(self):
        if "." in self.table:
            schema_ns = self.table.rsplit(".", 1)[0]
            self.spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_ns}")
        self.spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {self.table} (
                run_id           STRING,
                source_name      STRING,
                source_type      STRING,
                stage            STRING,
                row_count        LONG,
                duration_seconds DOUBLE,
                status           STRING,
                error_message    STRING,
                quality_results  STRING,
                logged_at        TIMESTAMP
            ) USING DELTA
        """)