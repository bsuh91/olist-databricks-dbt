# 01: Raw → Bronze setup, explained

A walkthrough of everything in `databricks/` and `.github/workflows/`: what each file and setting
does, why it was chosen, and what the alternatives were. Read it top to bottom once, then use it
as a reference.

**Contents**
1. [The problem we're solving](#1-the-problem-were-solving)
2. [Vocabulary](#2-vocabulary)
3. [How the pieces fit together](#3-how-the-pieces-fit-together)
4. [`databricks.yml`: the bundle](#4-databricksyml-the-bundle)
5. [`resources/unity_catalog.yml`: where data lives](#5-resourcesunity_catalogyml-where-data-lives)
6. [The landing layout: the contract with yourself](#6-the-landing-layout-the-contract-with-yourself)
7. [`resources/bronze.pipeline.yml`: the pipeline definition](#7-resourcesbronzepipelineyml-the-pipeline-definition)
8. [`bronze_tables.py`: the ingestion code](#8-bronze_tablespy-the-ingestion-code)
9. [`resources/ingest.job.yml`: orchestration](#9-resourcesingestjobyml-orchestration)
10. [`.github/workflows/databricks-bundle.yml`: CI/CD](#10-githubworkflowsdatabricks-bundleyml-cicd)
11. [What happens when you run `bundle deploy`](#11-what-happens-when-you-run-bundle-deploy)
12. [From bronze to SCD: why bronze looks like this](#12-from-bronze-to-scd-why-bronze-looks-like-this)
13. [Check your understanding](#13-check-your-understanding)

---

## 1. The problem we're solving

We have 9 static Olist CSVs. We want to **pretend** they come from a live system that sends us
files every day, so that downstream (dbt) we can practise building history: SCD Type 1 and Type 2.

So the raw → bronze half has one job:

> Take whatever files arrive each day and store them **completely, permanently, and with a record
> of when they arrived**, without changing them.

Everything in `databricks/` serves that sentence.

---

## 2. Vocabulary

| Term | Meaning |
|---|---|
| **Medallion architecture** | Organising data in layers of increasing quality: **bronze** (raw, as delivered) → **silver** (cleaned, typed, deduplicated, history tracked) → **gold** (business-ready: facts and dimensions, aggregates). |
| **Unity Catalog (UC)** | Databricks' governance layer. Every table, view, volume and so on has a 3-part name `catalog.schema.object` and permissions. |
| **Catalog** | Top level of UC. We use one per environment: `olist_dev`. |
| **Schema** | A group of objects inside a catalog (like a database). We have `raw` and `bronze`. |
| **Volume** | A UC object that stores **files** (not tables). Its path is `/Volumes/<catalog>/<schema>/<volume>/`. |
| **Delta table** | Databricks' default table format: Parquet files plus a transaction log. It supports ACID, time travel and schema enforcement. |
| **Managed table/volume** | UC decides where the data is physically stored and manages its lifecycle. This is the recommended default. |
| **Auto Loader** | A Spark reader (`format("cloudFiles")`) that discovers **new** files in a folder and processes each file exactly once. |
| **Lakeflow Spark Declarative Pipelines** | Databricks' framework for declaring tables as Python/SQL functions. Databricks runs them, tracks state, retries and shows lineage. Formerly "Delta Live Tables (DLT)". |
| **Streaming table** | A table defined by a streaming read. Each pipeline run processes only *new* input and appends it. |
| **Declarative Automation Bundle** | Files (`databricks.yml` + resources) that describe your Databricks objects as code. Deployed with the `databricks` CLI. Formerly "Databricks Asset Bundles (DABs)". |
| **Target** | An environment in a bundle (`dev`, `prod`), each with its own settings. |
| **Job** | Databricks' orchestrator: runs tasks (pipelines, notebooks, dbt…) on a schedule or trigger. |
| **CI/CD** | Continuous Integration / Continuous Deployment: automatically check and deploy code when it changes in Git. |

---

## 3. How the pieces fit together

```
                 ┌──────────────── databricks/ (the bundle) ────────────────┐
                 │                                                          │
 you upload ──▶  │  olist_dev.raw.landing   (volume, files)                 │
 CSV files       │        │                                                 │
                 │        │ new files detected                              │
                 │        ▼                                                 │
                 │  job: olist_ingest  ── starts ──▶  pipeline: olist_bronze│
                 │                                         │ Auto Loader    │
                 │                                         ▼                │
                 │                           olist_dev.bronze.customers     │
                 │                           olist_dev.bronze.orders  … (9) │
                 └──────────────────────────────────────────────────────────┘
                                                           │
                                                           ▼
                                                 dbt (later): silver, gold

 GitHub: PR ──▶ validate bundle      merge to main ──▶ deploy bundle to workspace
```

Two different kinds of "running" happen here, and they are easy to confuse:

- **Deploying** (`databricks bundle deploy`) *creates or updates the definitions*: the schemas,
  volume, pipeline and job. No data moves.
- **Running** (the job or pipeline) *moves data*: files → bronze tables.

You deploy when **code** changes. You run when **data** arrives.

---

## 4. `databricks.yml`: the bundle

```yaml
bundle:
  name: olist_ingestion
```
The bundle's identity. The CLI uses it to name the folder in your workspace where deployment state
is kept (`/Workspace/Users/<you>/.bundle/olist_ingestion/dev/`). Rename it and the CLI sees a *new*
bundle, then deploys a second copy of everything. Choose it once.

```yaml
include:
  - resources/*.yml
```
Pulls every YAML file in `resources/` into this bundle. You *could* put everything in
`databricks.yml`, but splitting by kind (catalog objects / pipeline / job) keeps each file small.
This is the layout Databricks' own templates use.

```yaml
variables:
  catalog:
    description: Unity Catalog catalog for this environment (one catalog per env).
```
Declares a variable. Everywhere else we write `${var.catalog}` instead of `olist_dev`.
**Why:** Databricks' guidance is to parameterise only what changes between environments. The
catalog is exactly that: same code, different catalog.

```yaml
targets:
  dev:
    default: true
    workspace:
      host: https://dbc-258639a3-a4cf.cloud.databricks.com
    variables:
      catalog: olist_dev
```
- `targets` = environments. We only have `dev`.
- `default: true`: running `databricks bundle deploy` without `--target` uses dev.
- `workspace.host`: which workspace to deploy to.
- `variables.catalog`: the value of `${var.catalog}` for this target.

**Why no `mode: development`?** Bundles have a `development` mode that's great for teams: it
prefixes everything you deploy with `[dev yourname]` / `dev_yourname_` so developers don't collide.
But it also renames **schemas**, so `bronze` would become `dev_yourname_bronze`. dbt will need fixed
schema names to read from, and you're the only developer, so we isolate environments with the
**catalog** instead. In a real team you'd likely use development mode for personal sandboxes plus
`mode: production` for prod.

The commented-out `prod` target shows how a second environment would look: same files, different
catalog. That is the whole point of variables.

---

## 5. `resources/unity_catalog.yml`: where data lives

```yaml
resources:
  schemas:
    raw:
      catalog_name: ${var.catalog}
      name: raw
    bronze:
      catalog_name: ${var.catalog}
      name: bronze
  volumes:
    landing:
      catalog_name: ${var.catalog}
      schema_name: ${resources.schemas.raw.name}
      name: landing
      volume_type: MANAGED
```

This creates `olist_dev.raw`, `olist_dev.bronze` and `olist_dev.raw.landing`.

**The key (`raw:`, `bronze:`, `landing:`) vs `name:`.** The key is the bundle's *internal* handle,
used for references. `name` is the real name in Unity Catalog. They happen to match here, but they
don't have to.

**`${resources.schemas.raw.name}`** is a *reference*. Instead of typing `raw` again, the volume
points at the schema resource. Two benefits: rename the schema in one place and everything follows,
and the bundle knows the volume **depends on** the schema, so it creates the schema first.

**Why a `raw` schema with a volume, rather than files somewhere random?**
- Older Databricks projects put files in DBFS (`dbfs:/FileStore/...`) or mounted cloud storage.
  Both are now legacy: no fine-grained permissions, no lineage.
- A UC volume gives files the same governance as tables. You can see it in Catalog Explorer, grant
  access to it, and track lineage from file → table.

**Why `MANAGED`?** UC picks and manages the storage. The alternative, `EXTERNAL`, points at your own
cloud bucket. That's needed when another system writes there, but Free Edition has no bucket of
your own, and managed is the recommended default.

**Why isn't the catalog in here?** Creating catalogs usually takes admin-level rights and is done
once per environment by a platform team, so bundles conventionally assume the catalog exists. You
run `CREATE CATALOG IF NOT EXISTS olist_dev;` by hand once.

> ⚠️ Because the bundle *owns* these schemas, `databricks bundle destroy` deletes them **and
> their data**. That's fine for a learning project. In real life, data-bearing schemas are often
> created outside the bundle for exactly this reason.

---

## 6. The landing layout: the contract with yourself

```
/Volumes/olist_dev/raw/landing/<table>/load_date=YYYY-MM-DD/<file>.csv
```

A **contract** is an agreement about the shape of the input. The code depends on it, so you must
follow it when uploading. Each part has a reason:

| Part | Why |
|---|---|
| `<table>/` first | Each bronze table reads **only its own folder**. Auto Loader lists that folder to find new files; a smaller folder means faster, cheaper listing. A file can't end up in the wrong table. |
| `load_date=YYYY-MM-DD/` second | Records **which business day** the file represents. This is the only place that date exists. The CSV rows don't contain it, so bronze extracts it from the path. |
| `key=value` style | Called **Hive-style partitioning**. Tools recognise `load_date=2017-01-05` as "column `load_date` has value `2017-01-05`". Auto Loader may even infer it as a column on its own. You'll see when you run it. We still extract it explicitly in TODO 2 so we control the name and type. |
| ISO date `YYYY-MM-DD` | Sorts correctly as text and parses unambiguously. |

**Load date vs ingestion time: two different clocks.**
- `load_date` = the business date the data *represents* ("this is the customers table as of 2017-01-05").
- `_ingested_at` = when Databricks *actually read* it (today, in real time).

You'll upload 2017 data in 2026. Downstream history (SCD2 `valid_from` / `valid_to`) must use the
**business** date, not the ingestion time, so we keep both.

**Never overwrite a landed file.** Auto Loader keeps a list of every file path it has processed and
won't reprocess one. If you overwrite `customers/load_date=2017-01-05/customers.csv`, the change is
silently ignored (by default). Landing zones are treated as **immutable**: to correct something,
land a new file (e.g. a new date). This immutability is also what makes bronze trustworthy.

**What goes in each drop**

| Kind | Tables | Content of each daily drop |
|---|---|---|
| dim | customers, sellers, products, product_category_name_translation, geolocation | The **whole** table as it looks that day (a *full snapshot*). |
| fact | orders, order_items, order_payments, order_reviews | Only that day's transactions (a *delta*). |

This is how many real source systems deliver data: small reference tables are dumped in full, big
transaction tables are sent incrementally.

---

## 7. `resources/bronze.pipeline.yml`: the pipeline definition

```yaml
resources:
  pipelines:
    olist_bronze:
      name: olist_bronze
      catalog: ${var.catalog}
      schema: ${resources.schemas.bronze.name}
      serverless: true
      channel: CURRENT
      root_path: ../src/bronze
      libraries:
        - glob:
            include: ../src/bronze/transformations/**
      configuration:
        landing_path: /Volumes/${var.catalog}/${resources.schemas.raw.name}/${resources.volumes.landing.name}
```

Setting by setting:

| Setting | Meaning | Why |
|---|---|---|
| `name` | Display name in the Jobs & Pipelines UI | |
| `catalog`, `schema` | Default home for every table the pipeline creates. `@dp.table(name="customers")` → `olist_dev.bronze.customers`. | Tables land in the right place without hardcoding it in Python. |
| `serverless: true` | Databricks provides and scales compute automatically. | Free Edition is serverless-only. It's also the recommended default now: no cluster sizing. |
| `channel: CURRENT` | Which runtime release to use: `CURRENT` (stable) or `PREVIEW` (newest features). | Stability. |
| `root_path` | The pipeline's source folder. It's put on Python's import path, so you can later split helpers into modules and `import` them. | Room to grow. |
| `libraries.glob.include` | **Which files are pipeline code.** Every `.py`/`.sql` under `transformations/` gets loaded. | Adding a file to that folder adds it to the pipeline. No YAML change needed. |
| `configuration` | Key/value settings passed into the code. | Keeps the volume path, which depends on the catalog, out of the Python file. Code reads it with `spark.conf.get("landing_path")`. |

**Triggered vs continuous.** Pipelines can run *continuously* (always on, processing files within
seconds) or be *triggered* (process everything new, then stop). We didn't set `continuous`, so it
defaults to **triggered**. Daily drops don't need an always-on cluster, and triggered costs far
less.

**Paths are relative to the YAML file**, which is why they start with `../`. They go from
`resources/` up to `databricks/`, then into `src/`.

---

## 8. `bronze_tables.py`: the ingestion code

### 8.1 Imports and config

```python
from pyspark import pipelines as dp
from pyspark.sql import functions as F

LANDING_PATH = spark.conf.get("landing_path")
```
- `pyspark.pipelines` (aliased `dp`) is the current Python API for declarative pipelines. In older
  tutorials you'll see `import dlt` and `@dlt.table`. It's the same idea under the old name.
- `spark` is provided automatically inside a pipeline. You don't create it.
- `spark.conf.get("landing_path")` reads the value from the YAML `configuration` block.

### 8.2 The `SOURCES` dictionary: metadata-driven design

```python
SOURCES = {
    "customers": {"kind": "dim", "keys": ["customer_id"]},
    ...
    "order_items": {"kind": "fact", "keys": ["order_id", "order_item_id"]},
}
```
One entry per source table. **This is configuration, not logic.**

- The dictionary key (`"customers"`) is both the landing folder name *and* the bronze table name.
  That's why folder names in the landing layout matter.
- `kind` documents whether drops are full snapshots (`dim`) or daily deltas (`fact`). Bronze treats
  them identically (append everything); the label exists for you and for silver.
- `keys` documents the **business key**: what uniquely identifies a row in the source. Bronze does
  *not* enforce uniqueness (each dim key appears once per day by design). Silver/dbt will use these.
  Notice some keys are **composite**: an order item is identified by `order_id` + `order_item_id`.
- `geolocation` has no natural key. It's ~1M rows of zip-code coordinates with duplicates. That's a
  real-world data quirk you'll deal with in silver.

**Why metadata-driven?** The alternative is nine copies of the same function. With copies, fixing a
bug means fixing it nine times, and the copies drift apart. With config + one function, behaviour
is identical for every table and adding a table is one line. This pattern ("config-driven
ingestion" / "metadata-driven framework") is common in industry and a frequent interview topic.

### 8.3 The factory function, and why it's a function at all

```python
def define_bronze_table(source: str, cfg: dict):

    @dp.table(
        name=source,
        comment=f"Raw Olist {source} ...",
        table_properties={"quality": "bronze"},
    )
    def _bronze():
        source_path = f"{LANDING_PATH}/{source}/"
        df = ...   # TODO 1
        return df  # after TODO 2

    return _bronze


for source_name, source_cfg in SOURCES.items():
    define_bronze_table(source_name, source_cfg)
```

How declarative pipelines work: **you don't call `_bronze()` yourself.** The `@dp.table` decorator
*registers* the function. When the pipeline runs, Databricks calls every registered function, takes
the DataFrame each one returns, and writes it to the named table.

Because `_bronze()` returns a **streaming** DataFrame (from `readStream`), the table becomes a
**streaming table**: each run appends only data from new files.

**Why wrap it in `define_bronze_table`?** This is a classic Python trap called *late binding in
closures*. If you wrote the decorator directly inside the `for` loop, every inner function would
look up `source` when it **runs**, not when it was **defined**. By then the loop has finished, so
all nine tables would read the *last* source's folder. Calling a separate function per iteration
gives each `_bronze` its own fixed copy of `source`. Remember this one; it bites everyone once.

- `comment` shows up as the table description in Catalog Explorer. Free documentation.
- `table_properties={"quality": "bronze"}` is a tag. It does nothing functionally, but makes tables
  searchable and self-describing. It's a common convention.

### 8.4 TODO 1: the Auto Loader read (you write this)

What to decide, and why each option matters:

| Option | Decision to make |
|---|---|
| `.format("cloudFiles")` | This is what makes it Auto Loader rather than a plain file read. |
| `cloudFiles.format` = `csv` | The underlying file type. |
| `header` = `true` | Olist files have a header row. Without it, the header becomes a data row and columns are named `_c0, _c1…`. |
| `cloudFiles.inferColumnTypes` | **Off (default)** → every column is `STRING`. **On** → Auto Loader guesses `INT`, `DOUBLE`, `TIMESTAMP`… The common bronze practice is **off**: a bad value (`"N/A"` in a number column) can never break ingestion, and silver casts types deliberately. Bronze's job is to *never lose data*, not to be convenient. |
| `cloudFiles.schemaEvolutionMode` | What happens if a new column appears in a later file. The default `addNewColumns` stops the stream, updates the schema, and continues on restart. Read the docs for `rescue` and `none`, and pick one deliberately. |
| `multiLine` / `escape` | `order_reviews` has free-text comments containing line breaks and quotes. Without `multiLine`, one review can split into several broken rows. |

Things you **don't** need to set inside a pipeline: `cloudFiles.schemaLocation` and the
checkpoint location. The pipeline manages both. In a plain (non-pipeline) Auto Loader job you'd
have to provide them.

**`_rescued_data`.** With an inferred schema, Auto Loader adds this column automatically. Any value
that doesn't fit the schema (unexpected column, type mismatch, wrong casing) is saved there as JSON
instead of being dropped. It should be `NULL`. Non-null means something changed upstream.

### 8.5 TODO 2: metadata columns (you write this)

| Column | Source | Why |
|---|---|---|
| `_ingested_at` | current timestamp | When Databricks read it. Used for debugging and auditing. |
| `_source_file` | `_metadata.file_path` | Exactly which file each row came from. When a number looks wrong, you can trace it to a file. |
| `_load_date` | parse `load_date=YYYY-MM-DD` out of `_metadata.file_path`, cast to `DATE` | The business date. **This drives SCD later.** |

`_metadata` is a hidden column that every file-based read in Databricks provides (`file_path`,
`file_name`, `file_size`, `file_modification_time`…). You have to `select` it explicitly to see it.

**Why the `_` prefix?** It avoids name clashes with source columns and makes "this column was added
by the platform, not by the source" obvious at a glance.

### 8.6 Optional: expectations

```python
@dp.expect("no_rescued_data", "_rescued_data IS NULL")
```
An **expectation** is a data quality rule attached to a table. `expect` records violations in the
pipeline's metrics but keeps the row. `expect_or_drop` drops bad rows, and `expect_or_fail` stops
the pipeline. In bronze you normally only *warn* (`expect`), because bronze must not lose data. Strict
rules belong in silver.

---

## 9. `resources/ingest.job.yml`: orchestration

```yaml
resources:
  jobs:
    olist_ingest:
      name: olist_ingest
      trigger:
        pause_status: PAUSED
        file_arrival:
          url: /Volumes/${var.catalog}/${resources.schemas.raw.name}/${resources.volumes.landing.name}/
          wait_after_last_change_seconds: 300
      max_concurrent_runs: 1
      tasks:
        - task_key: bronze
          pipeline_task:
            pipeline_id: ${resources.pipelines.olist_bronze.id}
```

**Why a job, if the pipeline can run by itself?** A pipeline knows *how* to build tables. A job
decides *when* and *in what order* things run. Later the job gets a second task (dbt) that runs
after `bronze`, so one trigger runs the whole medallion flow.

| Setting | Meaning |
|---|---|
| `trigger.file_arrival.url` | Watch the landing volume; start a run when new files appear. **Event-driven**: no fixed schedule. |
| `wait_after_last_change_seconds: 300` | Wait until nothing new has arrived for 5 minutes before starting. Uploading 9 files then gives one run, not nine. |
| `pause_status: PAUSED` | The trigger is off after deploy, so nothing runs until you choose. Unpause in the UI or change it to `UNPAUSED`. You can always run it manually: `databricks bundle run olist_ingest`. |
| `max_concurrent_runs: 1` | Never two runs at once. Two simultaneous runs of the same pipeline would conflict. |
| `pipeline_task.pipeline_id` | `${resources.pipelines.olist_bronze.id}` is a reference resolved **at deploy time**. The pipeline's ID doesn't exist until it's created, so the bundle creates the pipeline first, then fills the ID into the job. |

**Alternatives:** a `schedule` (cron: "every day at 06:00") is the other common option. A schedule
fits when data arrives at a known time. File arrival fits here because *you* decide when a day
lands.

---

## 10. `.github/workflows/databricks-bundle.yml`: CI/CD

**The idea:** the `main` branch is the single source of truth for what's deployed. Nobody deploys
from a laptop. Git decides.

```yaml
on:
  pull_request:
    paths: ["databricks/**", ".github/workflows/databricks-bundle.yml"]
  push:
    branches: [main]
    paths: [...]
  workflow_dispatch:
```
- Runs on **pull requests** and on **pushes to `main`** (i.e. merges), but only when files under
  `databricks/` or the workflow itself change. When you work on dbt later, this won't fire.
- `workflow_dispatch` adds a "Run workflow" button in GitHub for manual runs.

```yaml
concurrency:
  group: databricks-bundle-${{ github.ref }}
  cancel-in-progress: false
```
Two deploys to the same workspace at the same time could interfere, so runs for the same branch
queue up instead of overlapping. `cancel-in-progress: false` means a deploy that has started is
never killed halfway.

```yaml
env:
  DATABRICKS_HOST: ${{ secrets.DATABRICKS_HOST }}
  DATABRICKS_TOKEN: ${{ secrets.DATABRICKS_TOKEN }}
```
The CLI reads these environment variables to log in. The values come from **GitHub secrets**:
encrypted, never shown in logs, never in the repo. A personal access token (PAT) is the simple
option. The industry best practice is a **service principal** (a non-human identity) with OAuth,
so deployments don't depend on your personal account.

```yaml
jobs:
  validate:
    steps:
      - uses: actions/checkout@v4          # get the repo's code
      - uses: databricks/setup-cli@main    # install the databricks CLI
      - run: databricks bundle validate --target dev

  deploy-dev:
    needs: validate
    if: github.event_name == 'push' || github.event_name == 'workflow_dispatch'
    environment: dev
    steps:
      - ... same setup ...
      - run: databricks bundle deploy --target dev
```
- **`validate`** runs on every trigger. It checks YAML syntax, resolves variables and references,
  and asks the workspace whether everything makes sense, **without changing anything**. That's the
  safety net on pull requests.
- **`deploy-dev`** runs only after `validate` passes (`needs`) and only on merges or manual runs
  (`if`), never on a PR. A PR that hasn't been reviewed shouldn't change your workspace.
- `environment: dev` ties the job to a GitHub *Environment*, where you can later add protection
  rules (e.g. "require approval before deploying to prod").
- `defaults.run.working-directory: databricks` runs every command inside `databricks/`, where
  `databricks.yml` lives.

**The workflow you'll follow:** branch → change code → push → open a PR (validate runs) →
merge (deploy runs).

---

## 11. What happens when you run `bundle deploy`

1. The CLI reads `databricks.yml` and the included `resources/*.yml`.
2. It picks the target (`dev`) and substitutes variables (`${var.catalog}` → `olist_dev`).
3. It uploads source files (`src/…`) to `/Workspace/Users/<you>/.bundle/olist_ingestion/dev/files/`.
4. It creates or updates each resource, in dependency order: schemas → volume → pipeline → job.
5. It records what it deployed (the *deployment state*), so the next deploy knows what to update
   and what to delete. A local cache of this lives in `databricks/.databricks/`, which is
   git-ignored.

Deploying again with no changes does nothing. Delete a resource from the YAML and the next deploy
**deletes it from the workspace**. The YAML is the truth.

After deploying, look in the UI:
- **Catalog** → `olist_dev` → `raw` (with the `landing` volume) and `bronze` (empty until the first run)
- **Jobs & Pipelines** → `olist_ingest` and `olist_bronze`

---

## 12. From bronze to SCD: why bronze looks like this

Suppose you upload customers for three days and edit one row by hand:

| `_load_date` | customer_id | city |
|---|---|---|
| 2017-01-05 | c1 | sao paulo |
| 2017-01-05 | c2 | rio de janeiro |
| 2017-01-06 | c1 | **campinas** ← you edited this |
| 2017-01-06 | c2 | rio de janeiro |
| 2017-01-07 | c1 | campinas |
| *(c2 missing)* | | ← you deleted this row |

Bronze contains **all** of these rows. It doesn't know what an "update" or "delete" is; it just
keeps every snapshot. From this, dbt (silver) can derive:

- **SCD Type 1** (overwrite, current value only): c1 → campinas. c2 → deleted (or flagged).
- **SCD Type 2** (keep history):
  - c1, sao paulo, valid 2017-01-05 → 2017-01-06
  - c1, campinas, valid 2017-01-06 → current
  - c2, rio de janeiro, valid 2017-01-05 → 2017-01-07 (closed because it disappeared)

This only works because bronze:
1. **kept every snapshot** (append-only, no dedup);
2. **knows which day each row belongs to** (`_load_date`, from the folder);
3. **didn't change any values** (as-is).

Lose any one of those and the history can't be rebuilt. That's why bronze is "boring" on purpose.

---

## 13. Check your understanding

Try to answer these before peeking at the files.

1. What's the difference between *deploying* the bundle and *running* the job?
2. Why is `${var.catalog}` used instead of writing `olist_dev` everywhere?
3. You upload `customers/load_date=2017-01-05/customers.csv`, notice a mistake, fix the CSV and
   upload it again to the **same path**. What happens in bronze? What should you do instead?
4. Why do bronze columns stay as `STRING`?
5. Why is `define_bronze_table` a separate function instead of putting `@dp.table` inside the
   `for` loop?
6. What's the difference between `_load_date` and `_ingested_at`? Which one drives SCD2 dates?
7. A PR is open that changes `bronze.pipeline.yml`. Which GitHub Actions job runs, and does
   anything change in your workspace?
8. Why is the landing layout `<table>/load_date=…/` and not `load_date=…/<table>/`?
9. In SCD2 terms, how does silver know customer c2 was deleted, given bronze never received a
   "delete" record?
