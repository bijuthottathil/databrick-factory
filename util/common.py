# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "2"
# ///
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType
from typing import Dict, List, Optional


# ── Null handling ─────────────────────────────────────────────────────────────

def drop_null_rows(df: DataFrame, subset: Optional[List[str]] = None) -> DataFrame:
    """
    Drop rows where any column (or columns in subset) is null.
    subset=None drops rows that have a null in ANY column.
    """
    return df.dropna(subset=subset)


def fill_nulls(df: DataFrame, fill_map: Dict[str, object]) -> DataFrame:
    """
    Replace nulls with specified values per column.
    Example: fill_nulls(df, {"region": "Unknown", "amount": 0.0})
    """
    return df.fillna(fill_map)


def replace_blank_strings_with_null(df: DataFrame) -> DataFrame:
    """Convert whitespace-only strings to null across all string columns."""
    for col_name, dtype in df.dtypes:
        if dtype == "string":
            df = df.withColumn(
                col_name,
                F.when(F.trim(F.col(col_name)) == "", None).otherwise(F.col(col_name))
            )
    return df


# ── Date utilities ────────────────────────────────────────────────────────────

def standardize_date(
    df: DataFrame,
    col_name: str,
    input_format: str,
    output_format: str = "yyyy-MM-dd"
) -> DataFrame:
    """
    Parse a date string column from input_format and rewrite in output_format.
    Example: standardize_date(df, "order_date", "MM/dd/yyyy")
    Rows that fail to parse are set to null (safe — no exception thrown).
    """
    parsed = F.to_date(F.col(col_name), input_format)
    return df.withColumn(col_name, F.date_format(parsed, output_format))


def standardize_timestamp(
    df: DataFrame,
    col_name: str,
    input_format: str,
    output_format: str = "yyyy-MM-dd HH:mm:ss"
) -> DataFrame:
    """
    Parse a timestamp string column from input_format and rewrite in output_format.
    Example: standardize_timestamp(df, "created_at", "dd-MM-yyyy HH:mm")
    """
    parsed = F.to_timestamp(F.col(col_name), input_format)
    return df.withColumn(col_name, F.date_format(parsed, output_format))


def add_date_parts(df: DataFrame, date_col: str) -> DataFrame:
    """
    Expand a date column into year, month, day, and day-of-week columns.
    Useful for partitioning or reporting.
    Example adds: order_date_year, order_date_month, order_date_day, order_date_dow
    """
    prefix = date_col
    return (
        df
        .withColumn(f"{prefix}_year",  F.year(F.col(date_col)))
        .withColumn(f"{prefix}_month", F.month(F.col(date_col)))
        .withColumn(f"{prefix}_day",   F.dayofmonth(F.col(date_col)))
        .withColumn(f"{prefix}_dow",   F.dayofweek(F.col(date_col)))
    )


# ── String utilities ──────────────────────────────────────────────────────────

def trim_strings(df: DataFrame) -> DataFrame:
    """Trim leading/trailing whitespace from every string column."""
    for col_name, dtype in df.dtypes:
        if dtype == "string":
            df = df.withColumn(col_name, F.trim(F.col(col_name)))
    return df


def normalize_column_names(df: DataFrame) -> DataFrame:
    """
    Lowercase all column names and replace spaces/hyphens with underscores.
    Prevents schema mismatches caused by inconsistent source naming.
    """
    renamed = {c: c.strip().lower().replace(" ", "_").replace("-", "_") for c in df.columns}
    for old, new in renamed.items():
        if old != new:
            df = df.withColumnRenamed(old, new)
    return df


def rename_columns(df: DataFrame, rename_map: Dict[str, str]) -> DataFrame:
    """
    Rename specific columns using a mapping dict.
    Example: rename_columns(df, {"amt": "amount", "qty": "quantity"})
    """
    for old_name, new_name in rename_map.items():
        if old_name in df.columns:
            df = df.withColumnRenamed(old_name, new_name)
    return df


# ── Type casting ──────────────────────────────────────────────────────────────

def cast_columns(df: DataFrame, type_map: Dict[str, str]) -> DataFrame:
    """
    Cast columns to specified Spark SQL types.
    Example: cast_columns(df, {"amount": "double", "quantity": "int"})
    """
    for col_name, target_type in type_map.items():
        if col_name in df.columns:
            df = df.withColumn(col_name, F.col(col_name).cast(target_type))
    return df


# ── Row deduplication ─────────────────────────────────────────────────────────

def drop_duplicates(df: DataFrame, subset: Optional[List[str]] = None) -> DataFrame:
    """
    Drop duplicate rows. If subset is given, duplicates are based on those columns only.
    Example: drop_duplicates(df, subset=["order_id"])
    """
    return df.dropDuplicates(subset) if subset else df.dropDuplicates()


# ── Audit columns ─────────────────────────────────────────────────────────────

def add_audit_columns(df: DataFrame, source_name: str = "") -> DataFrame:
    """
    Append standard audit columns: _processed_at and _source_name.
    Call this last in your pre_process chain so it is always present.
    """
    df = df.withColumn("_processed_at", F.current_timestamp())
    if source_name:
        df = df.withColumn("_source_name", F.lit(source_name))
    return df


# ── Convenience: full default clean ──────────────────────────────────────────

def default_clean(df: DataFrame, source_name: str = "") -> DataFrame:
    """
    Opinionated default cleaning pipeline applied to every source.
    Order: normalize names → trim → blank→null → drop dupes → audit columns.
    """
    df = normalize_column_names(df)
    df = trim_strings(df)
    df = replace_blank_strings_with_null(df)
    df = drop_duplicates(df)
    df = add_audit_columns(df, source_name)
    return df