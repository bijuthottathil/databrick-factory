# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "2"
# ///
import yaml
import os


def load_config(config_path: str = None) -> list:
    if config_path is None:
        try:
            # Local execution: resolve relative to this file
            config_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "etl_config.yaml")
        except NameError:
            # Databricks: __file__ is not defined in notebook context.
            # Climb from the calling pipeline notebook (e.g. pipelines/bronze_notebook)
            # two levels up to the framework root, then into config/.
            nb_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
            framework_root = "/Workspace/" + "/".join(nb_path.strip("/").split("/")[:-2])
            config_path = f"{framework_root}/config/etl_config.yaml"

    with open(config_path, "r") as f:
        data = yaml.safe_load(f)

    return [s for s in data["sources"] if s.get("is_active", True)]