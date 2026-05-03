# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "2"
# ///
# BaseLoader and default_clean are in scope via loader_factory's %run chain

import json
import requests
import pandas as pd


class APIJsonLoader(BaseLoader):

    def read(self):
        url    = self.config["api_url"]
        method = self.config.get("method", "GET").upper()
        resp   = self._make_request(url, method)
        resp.raise_for_status()
        rows   = self._extract_rows(resp.json())
        if not rows:
            raise ValueError(f"API returned empty data from {url}")
        pdf = pd.DataFrame([self._flatten(r) for r in rows])
        return self.spark.createDataFrame(pdf)

    def _make_request(self, url, method):
        headers = {"Content-Type": "application/json", "Accept": "application/json"}
        headers.update(self.config.get("headers", {}))
        params = dict(self.config.get("query_params", {}))
        # Resolve API key: plain config value takes priority, then Databricks secret
        scope = self.config.get("api_key_secret_scope")
        key   = self.config.get("api_key_secret_name")
        if self.config.get("api_key"):
            api_key = self.config["api_key"]
        elif scope and key:
            api_key = dbutils.secrets.get(scope=scope, key=key)
        else:
            api_key = None
        if api_key:
            param_name  = self.config.get("api_key_param")
            header_name = self.config.get("api_key_header")
            if param_name:
                params[param_name] = api_key       # e.g. OpenWeatherMap: appid=<key>
            elif header_name:
                headers[header_name] = api_key     # e.g. X-Api-Key: <key>
        if method == "GET":
            return requests.get(url, headers=headers, params=params, timeout=30)
        if method == "POST":
            return requests.post(url, headers=headers, json=self.config.get("payload", {}), timeout=30)
        raise ValueError(f"Unsupported HTTP method: {method}")

    def _extract_rows(self, data):
        """Return a list of dicts from the API payload.

        - List response  → used as-is (e.g. bulk endpoints)
        - data_root set  → drill into that key (e.g. forecast: data_root=list)
        - Otherwise      → wrap the whole response dict in a list (single-object APIs)
        """
        if isinstance(data, list):
            return data
        if isinstance(data, dict):
            root = self.config.get("data_root")
            if root:
                node = data[root]
                return node if isinstance(node, list) else [node]
            return [data]
        raise ValueError(f"Unexpected JSON root type: {type(data).__name__}")

    def _flatten(self, obj, prefix="", sep="_"):
        """Recursively flatten nested dicts; lists are serialised to JSON strings."""
        if not isinstance(obj, dict):
            return {prefix: obj} if prefix else {}
        result = {}
        for k, v in obj.items():
            new_key = f"{prefix}{sep}{k}" if prefix else k
            if isinstance(v, dict):
                result.update(self._flatten(v, new_key, sep))
            elif isinstance(v, list):
                result[new_key] = json.dumps(v)
            else:
                result[new_key] = v
        return result

    def pre_process(self, df):
        return default_clean(df, source_name=self.config["source_name"])

    def _write(self, df):
        output_path = self.config["bronze_path"]
        df.coalesce(1).write.format("csv").option("header", "true").mode("overwrite").save(output_path)
        print(f"[API-JSON] Written to {output_path} — {df.count()} rows")