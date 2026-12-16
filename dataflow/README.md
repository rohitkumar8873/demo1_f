# dataflow_demo1: exported from DataFlow

- `configs/bronze_sources/`: 2 item(s)
- `configs/silver_configs/`: 2 item(s)
- `configs/gold_configs/`: 1 item(s)
- `configs/dashboards/`: 1 item(s)
- `bundle/`: Databricks Asset Bundle. See `bundle/README.md` (`databricks bundle validate`, then `deploy`).

The JSON files are the saved configs exactly as DataFlow stores them in the catalog's `metadata` schema.
Keep them in Git to track changes. No credentials are included: API keys stay in the Databricks secret scope.
