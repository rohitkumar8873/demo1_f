# ruff: noqa: F821  -- `spark` is provided by the Databricks pipeline runtime
"""DataFlow pipeline, part 3 of 3: GOLD (Silver -> business aggregations).

One materialized view per enabled row in the gold_configs metadata table.
Reads the Silver tables defined in silver_pipeline.py; the pipeline works out the order between files.
The SQL was compiled, validated and dry-run by the backend before it was saved.
"""
import json

from pyspark import pipelines as dp

GOLD_CONFIG_TABLE = spark.conf.get("dataflow.gold_config_table", "")


def define_gold_table(target_table: str, sql: str) -> None:
    @dp.materialized_view(name=target_table, comment="Gold aggregation built from DataFlow metadata")
    def gold():
        return spark.sql(sql)


if GOLD_CONFIG_TABLE:
    for row in spark.read.table(GOLD_CONFIG_TABLE).where("enabled = true").collect():
        define_gold_table(row["target_table"], json.loads(row["config_json"])["sql"])
