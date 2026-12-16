# ruff: noqa: F821  -- `spark` is provided by the Databricks pipeline runtime
"""DataFlow pipeline, part 1 of 3: BRONZE (raw files -> streaming tables).

One streaming table per enabled source in the bronze_sources metadata table, read with Auto Loader.
Adds audit columns (_source_file, _file_modified_at, _ingested_at) and cleans column names.
The same pipeline also runs silver_pipeline.py and gold_pipeline.py; see README.md in this folder.
Nothing source-specific is hardcoded here; every source comes from the metadata table.
"""
import json
import re

from pyspark import pipelines as dp
from pyspark.sql import functions as F

CONFIG_TABLE = spark.conf.get("dataflow.bronze_config_table")
UNSAFE_CHARS = re.compile(r"[^0-9a-zA-Z_]+")


def clean_column(name: str) -> str:
    """'Unit Price ($)' -> 'unit_price' so every column is a valid Delta name."""
    cleaned = UNSAFE_CHARS.sub("_", name.strip()).strip("_").lower()
    return cleaned or "column"


def only_files_of(file_format: str) -> str:
    """Glob that keeps Auto Loader on this source's own file type, e.g. 'csv' -> '*.{[cC][sS][vV]}'.

    A landing folder can also hold an older file of another type (an Excel upload from before uploads were
    converted); without this filter Auto Loader would try to read it as CSV.
    """
    extensions = {"json": ["json", "jsonl", "ndjson"]}.get(file_format, [file_format])
    either_case = ["".join(f"[{c.lower()}{c.upper()}]" if c.isalpha() else c for c in ext) for ext in extensions]
    return "*.{" + ",".join(either_case) + "}"


def define_bronze_table(source: dict) -> None:
    options = json.loads(source["reader_options"] or "{}")

    @dp.table(
        name=source["target_table"],
        comment=f"Bronze: raw '{source['source_name']}' files from {source['landing_path']}",
        table_properties={"quality": "bronze", "dataflow.source_name": source["source_name"]},
    )
    def bronze():
        raw = (
            spark.readStream.format("cloudFiles")  # Auto Loader
            .option("cloudFiles.format", source["file_format"])
            .option("pathGlobFilter", only_files_of(source["file_format"]))
            .options(**options)
            .load(source["landing_path"])
        )
        # Audit columns: which file each row came from, and when it was loaded
        df = raw.select(
            "*",
            F.col("_metadata.file_path").alias("_source_file"),
            F.col("_metadata.file_modification_time").alias("_file_modified_at"),
            F.current_timestamp().alias("_ingested_at"),
        )
        renames = {c: clean_column(c) for c in raw.columns if not c.startswith("_") and clean_column(c) != c}
        return df.withColumnsRenamed(renames)


for row in spark.read.table(CONFIG_TABLE).where("enabled = true").collect():
    define_bronze_table(row.asDict())
