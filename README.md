# olist-databricks-dbt

A medallion lakehouse on the [Olist Brazilian e-commerce dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce),
built with Databricks (Free Edition) and dbt.

```
raw (UC volume)  ──Auto Loader / Lakeflow──▶  bronze  ──dbt──▶  silver  ──dbt──▶  gold
└──────────────── databricks/ ─────────────────────┘    └──────── dbt/ ────────┘
```

| Folder | Layer | Tooling |
|---|---|---|
| [`databricks/`](databricks/README.md) | raw → bronze | Declarative Automation Bundle, Lakeflow pipeline, Auto Loader |
| `dbt/` | silver → gold (SCD1/SCD2, dimensional model) | dbt on Databricks *(coming next)* |
| `.github/workflows/` | CI/CD | GitHub Actions |
