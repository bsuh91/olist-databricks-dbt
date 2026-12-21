# Databricks: raw → bronze

This folder is a **Declarative Automation Bundle** (formerly Databricks Asset Bundle). It holds the
ingestion half of the medallion architecture. Silver and gold live in `../dbt`.

```
databricks/
├── databricks.yml                     # bundle definition, variables, targets (envs)
├── resources/                         # what gets deployed, as YAML
│   ├── unity_catalog.yml              # schemas raw + bronze, volume raw.landing
│   ├── bronze.pipeline.yml            # Lakeflow pipeline: landing → bronze
│   └── ingest.job.yml                 # job: file-arrival trigger → pipeline
└── src/
    └── bronze/
        └── transformations/
            └── bronze_tables.py       # Auto Loader streaming tables (metadata-driven)
```

## Design decisions

| Decision | Choice | Why |
|---|---|---|
| Deployment | Declarative Automation Bundle, one bundle for all envs | Databricks' recommended IaC/CI-CD approach |
| Environments | One catalog per env (`olist_dev`; `olist_prod` stubbed) | Isolation via Unity Catalog, same code everywhere |
| Landing | UC managed volume `raw.landing` | Governed file storage, no cloud credentials needed |
| Ingestion | Auto Loader in a Lakeflow Spark Declarative Pipeline (serverless) | Incremental, exactly-once file tracking, managed checkpoints, lineage |
| Bronze tables | Append-only streaming tables, all columns kept, `_`-prefixed metadata | Faithful replay log; silver can be rebuilt from it at any time |
| Orchestration | Job with file-arrival trigger (paused by default) | Uploading a drop is the event that starts ingestion |
| CI/CD | GitHub Actions: validate on PR, deploy on merge to `main` | See `../.github/workflows/databricks-bundle.yml` |

## Simulated daily drops

The Olist dataset is 9 static CSVs. To practise SCD1/SCD2 downstream, they are delivered as
daily drops:

| Kind | Tables | Each drop contains |
|---|---|---|
| **dim** | customers, sellers, products, product_category_name_translation, geolocation | The **whole table** as of that day. A key missing from a later snapshot means a **hard delete**. Edit rows by hand to simulate SCD changes. |
| **fact** | orders, order_items, order_payments, order_reviews | Only **that day's transactions** |

### Landing layout (contract)

```
/Volumes/olist_dev/raw/landing/<table>/load_date=YYYY-MM-DD/<anything>.csv
```

For example, `landing/customers/load_date=2017-01-05/olist_customers_dataset.csv`.

- Use one folder per table, so each bronze table watches one path.
- `load_date` is the business date of the drop. Bronze reads it from the path into `_load_date`.
- Never overwrite or delete a file once it has landed. Auto Loader only ingests a given file path once.
  To correct a day, land a new file.

Upload with the CLI (or Catalog Explorer → volume → Upload):

```bash
databricks fs cp ./drops/customers/load_date=2017-01-05/ \
  dbfs:/Volumes/olist_dev/raw/landing/customers/load_date=2017-01-05/ --recursive
```

## Bronze tables

`olist_dev.bronze.<table>` contains every source column (as STRING, if you keep type inference off) plus:

| Column | Meaning |
|---|---|
| `_load_date` | Business date of the drop (from the path) |
| `_source_file` | Full path of the file the row came from |
| `_ingested_at` | When the pipeline ingested the row |
| `_rescued_data` | Added by Auto Loader. Values that didn't fit the schema. It should be NULL. |

## Getting started

1. **Install the CLI** and log in:
   ```bash
   winget install Databricks.DatabricksCLI
   databricks auth login --host https://<your-workspace>.cloud.databricks.com
   ```
2. **Set the host** in `databricks.yml` (`targets.dev.workspace.host`).
3. **Create the catalog** once. This is the only object not managed by the bundle. Run it in the SQL editor:
   ```sql
   CREATE CATALOG IF NOT EXISTS olist_dev;
   ```
4. **Deploy** from this folder:
   ```bash
   databricks bundle validate
   databricks bundle deploy
   ```
5. **Land a drop** in the volume (see above), then run it:
   ```bash
   databricks bundle run olist_ingest
   ```
6. **CI/CD:** add `DATABRICKS_HOST` and `DATABRICKS_TOKEN` as GitHub repo secrets.

## Your TODOs (learning path)

- [ ] `src/bronze/transformations/bronze_tables.py`: TODO 1, the Auto Loader read
- [ ] `src/bronze/transformations/bronze_tables.py`: TODO 2, the metadata columns
- [ ] Optional: an expectation on `_rescued_data IS NULL`
- [ ] Decide whether `geolocation` (~1M rows) is loaded daily or once
- [ ] Later: add a `scripts/` drop generator, and a dbt task to `ingest.job.yml`

## References

- [Declarative Automation Bundles](https://docs.databricks.com/aws/en/dev-tools/bundles)
- [Developer best practices](https://docs.databricks.com/aws/en/developers/best-practices)
- [Lakeflow pipeline best practices](https://docs.databricks.com/aws/en/ldp/best-practices)
- [Auto Loader best practices](https://docs.databricks.com/gcp/en/ingestion/cloud-object-storage/auto-loader/best-practices)
- [Medallion architecture](https://docs.databricks.com/aws/en/lakehouse/medallion)
