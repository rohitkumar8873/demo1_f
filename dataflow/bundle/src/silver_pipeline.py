# ruff: noqa: F821  -- `spark` is provided by the Databricks pipeline runtime
"""DataFlow pipeline, part 2 of 3: SILVER (Bronze -> cleaned, validated tables).

One materialized view (plus an optional quarantine view) per enabled row in the silver_configs metadata table.
Reads the Bronze tables defined in bronze_pipeline.py; the pipeline works out the order between files.
The backend compiled and dry-ran every rule before saving it; this file only applies them.
"""
import json

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

SILVER_CONFIG_TABLE = spark.conf.get("dataflow.silver_config_table", "")


def build_silver_df(cfg: dict, compiled: dict):
    """cleaned -> derived -> deduped -> final (same steps as the backend preview)."""
    df = spark.read.table(cfg["bronze_table"]).selectExpr(*compiled["select_exprs"])
    if compiled["derived_exprs"]:
        df = df.selectExpr("*", *compiled["derived_exprs"])
    if compiled["primary_keys"]:
        latest_first = Window.partitionBy(*compiled["primary_keys"]).orderBy(F.col("_ingested_at").desc())
        df = df.withColumn("_rn", F.row_number().over(latest_first)).where("_rn = 1").drop("_rn")
    if compiled["row_filter"]:
        df = df.where(compiled["row_filter"])
    return df


def define_silver_tables(cfg: dict) -> None:
    compiled = json.loads(cfg["config_json"])
    rules = compiled["expectations"]
    # NULL counts as a failure, exactly like the preview's COUNT_IF(NOT coalesce(...))
    as_check = lambda e: f"coalesce(({e['condition']}), false)"
    warn = {e["name"]: as_check(e) for e in rules if e["action"] == "warn"}
    drop = {e["name"]: as_check(e) for e in rules if e["action"] in ("drop", "quarantine")}
    quarantine = [e for e in rules if e["action"] == "quarantine"]

    template = compiled.get("custom_sql_template")
    if template:
        # Custom SQL step: the rule-based rows become a pipeline-only view, and the SQL reads it by name
        base_view = f"{cfg['source_name']}_before_custom_sql"

        def before_custom():
            return build_silver_df(cfg, compiled)

        dp.temporary_view(name=base_view)(before_custom)

        def rows():
            return spark.sql(template.format(source=base_view))  # {source} -> view name; {{ }} -> { }
    else:

        def rows():
            return build_silver_df(cfg, compiled)

    def silver():
        return rows()

    if warn:
        silver = dp.expect_all(warn)(silver)
    if drop:
        silver = dp.expect_all_or_drop(drop)(silver)
    dp.materialized_view(
        name=cfg["target_table"],
        comment=f"Silver for {cfg['source_name']} (rules from silver_configs)",
    )(silver)

    if quarantine:
        failed_any = " OR ".join(f"NOT {as_check(e)}" for e in quarantine)

        def quarantined():
            return (
                rows()
                .where(failed_any)
                .withColumn("_quarantined_at", F.current_timestamp())
            )

        dp.materialized_view(
            name=cfg["quarantine_table"],
            comment=f"Rows of {cfg['source_name']} that failed a quarantine rule",
        )(quarantined)


if SILVER_CONFIG_TABLE:
    for row in spark.read.table(SILVER_CONFIG_TABLE).where("enabled = true").collect():
        define_silver_tables(row.asDict())
