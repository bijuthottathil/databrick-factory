# Databricks notebook source
import json
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


class DataQualityChecker:
    """
    Runs configurable DQ checks on a Spark DataFrame and returns structured results.

    Config keys (all optional):
      quality_min_rows         int   — minimum acceptable row count (default 1)
      quality_null_check_cols  list  — columns that must have zero nulls (default [])
      quality_raise_on_failure bool  — raise ValueError on any failed check (default False)
    """

    def __init__(self, spark, config: dict):
        self.spark  = spark
        self.config = config

    def run_checks(self, df: DataFrame, stage: str) -> list:
        """Run all configured checks, print results, return list of result dicts."""
        df.cache()
        try:
            total  = df.count()
            unique = df.distinct().count()
            results = (
                [self._check_row_count(total, stage)]
                + self._check_nulls(df, stage)
                + [self._check_duplicates(total, unique, stage)]
            )
        finally:
            df.unpersist()

        for r in results:
            tag = "PASS" if r["passed"] else "FAIL"
            print(f"  [DQ][{stage}] {r['check']:<35s} {tag}  — {r['detail']}")

        failed = [r for r in results if not r["passed"]]
        if failed and self.config.get("quality_raise_on_failure", False):
            raise ValueError(
                f"[DQ] Quality failure at '{stage}': "
                + "; ".join(r["detail"] for r in failed)
            )

        return results

    def _check_row_count(self, count: int, stage: str) -> dict:
        min_rows = self.config.get("quality_min_rows", 1)
        return {
            "check":  "row_count",
            "stage":  stage,
            "passed": count >= min_rows,
            "value":  count,
            "detail": f"{count} rows (min required: {min_rows})",
        }

    def _check_nulls(self, df: DataFrame, stage: str) -> list:
        results = []
        for col in self.config.get("quality_null_check_cols", []):
            if col not in df.columns:
                results.append({
                    "check":  f"not_null:{col}",
                    "stage":  stage,
                    "passed": False,
                    "value":  None,
                    "detail": f"column '{col}' not found in dataframe",
                })
            else:
                null_count = df.filter(F.col(col).isNull()).count()
                results.append({
                    "check":  f"not_null:{col}",
                    "stage":  stage,
                    "passed": null_count == 0,
                    "value":  null_count,
                    "detail": f"{null_count} nulls in '{col}'",
                })
        return results

    def _check_duplicates(self, total: int, unique: int, stage: str) -> dict:
        dupes = total - unique
        return {
            "check":  "no_duplicates",
            "stage":  stage,
            "passed": dupes == 0,
            "value":  dupes,
            "detail": f"{dupes} duplicate rows",
        }