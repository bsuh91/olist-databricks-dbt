"""Bronze layer: one append-only streaming table per Olist source file.

Metadata-driven: instead of 9 near-identical table definitions, a single
factory function is called once per entry in SOURCES.

Bronze rules (Databricks medallion guidance):
  * Keep the source "as-is": every column, no business logic, no dedup.
  * Add ingestion metadata (when, from which file, which load date).
  * Ingest incrementally: Auto Loader only reads files it hasn't seen.
  * Keep everything. Dimension drops are FULL snapshots, so bronze holds
    every snapshot; dbt (silver) compares snapshots to derive SCD1/SCD2
    changes and hard deletes (a key missing from a snapshot = deleted).

Landing layout (see databricks/README.md):
  /Volumes/<catalog>/raw/landing/<table>/load_date=YYYY-MM-DD/<file>.csv
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

LANDING_PATH = spark.conf.get("landing_path")  # set in resources/bronze.pipeline.yml

# kind:
#   "dim"  -> each drop is a full snapshot of the table on load_date
#   "fact" -> each drop holds only that day's transactions
# keys: business key, documented here so silver/dbt can rely on it.
SOURCES = {
    "customers": {"kind": "dim", "keys": ["customer_id"]},
    "sellers": {"kind": "dim", "keys": ["seller_id"]},
    "products": {"kind": "dim", "keys": ["product_id"]},
    "product_category_name_translation": {"kind": "dim", "keys": ["product_category_name"]},
    # ~1M rows and no natural key. Consider loading it once rather than daily.
    "geolocation": {"kind": "dim", "keys": []},
    "orders": {"kind": "fact", "keys": ["order_id"]},
    "order_items": {"kind": "fact", "keys": ["order_id", "order_item_id"]},
    "order_payments": {"kind": "fact", "keys": ["order_id", "payment_sequential"]},
    "order_reviews": {"kind": "fact", "keys": ["review_id", "order_id"]},
}


def define_bronze_table(source: str, cfg: dict):
    """Register bronze.<source> as a streaming table fed by Auto Loader."""

    @dp.table(
        name=source,
        comment=f"Raw Olist {source} ({cfg['kind']}), appended per daily drop. Keys: {cfg['keys']}",
        table_properties={"quality": "bronze"},
    )
    # TODO (optional): add expectations, e.g. warn when Auto Loader had to
    # rescue data it couldn't fit into the schema (schema drift signal):
    # @dp.expect("no_rescued_data", "_rescued_data IS NULL")
    def _bronze():
        source_path = f"{LANDING_PATH}/{source}/"

        # TODO 1: Read the folder incrementally with Auto Loader.
        #   spark.readStream.format("cloudFiles")
        #   Options to look up / decide on:
        #     cloudFiles.format        -> csv
        #     header                   -> the Olist files have a header row
        #     cloudFiles.inferColumnTypes
        #         Common bronze practice: leave it off (everything as STRING)
        #         and cast in silver, so a bad value never breaks ingestion.
        #     cloudFiles.schemaEvolutionMode -> what happens when a column appears?
        #     multiLine / escape       -> order_reviews has comments with
        #                                 newlines and quotes inside them.
        #   Docs: https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/options
        df = ...

        # TODO 2: Add ingestion metadata columns (prefix with _ so they
        # never clash with source columns):
        #   _ingested_at  -> current timestamp
        #   _source_file  -> from the hidden _metadata column (_metadata.file_path)
        #   _load_date    -> the business date of the drop, parsed out of the
        #                    path ("load_date=YYYY-MM-DD"), cast to DATE.
        #                    Hint: F.regexp_extract
        #   Docs: https://docs.databricks.com/aws/en/ingestion/file-metadata-column
        return df

    return _bronze


for source_name, source_cfg in SOURCES.items():
    define_bronze_table(source_name, source_cfg)
