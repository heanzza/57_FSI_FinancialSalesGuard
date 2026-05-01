# Financial Sales Guard — Databricks Asset Bundle

A Databricks Asset Bundle (DAB) that deploys a securities sales governance checker, evaluating broker–customer conversations against Japan Securities Dealers Association (JSDA) self-regulatory rules.

## Architecture

```
bundle/
├── databricks.yml              ← Main config + targets (dev/prod)
├── resources/
│   ├── uc_resources.yml        ← Schema, Volumes (declarative)
│   └── app.yml                 ← Databricks App (declarative)
└── src/
    ├── app/                    ← Application source
    │   ├── app.py              ← FastAPI backend
    │   ├── index.html          ← SPA frontend
    │   ├── app.yaml            ← App env-var configuration
    │   └── requirements.txt    ← Python dependencies
    ├── data/                   ← Master data + reference PDFs
    │   ├── customer_master.json / _ddl.sql
    │   ├── product_master.json / _ddl.sql
    │   ├── governance_rules.json / _ddl.sql
    │   └── jsda_2025handbook.pdf
    └── scripts/
        ├── post_deploy.py      ← Provisions resources outside DAB
        └── lakebase_schema.sql ← Lakebase DDL
```

## Resource Coverage

| Resource | DAB (declarative) | post_deploy.py | Notes |
|---|:---:|:---:|---|
| Schema + Grants | ✅ | — | `resources/uc_resources.yml` |
| Volumes (raw_data, governance_docs) | ✅ | — | `resources/uc_resources.yml` |
| Databricks App | ✅ | — | `resources/app.yml` |
| Delta tables (DDL) | — | ✅ | DAB does not yet support `databricks_sql_table` |
| Delta tables (data load) | — | ✅ | Loaded via Spark / `execute_code` |
| PDF upload | — | ✅ | Uploaded to the governance_docs volume |
| **Lakebase instance** | — | ✅ | Provisioned via REST API |
| **Lakebase Sync Pipeline** | — | ✅ | Provisioned via REST API |
| **Lakebase Direct Tables + Index** | — | ✅ | DDL applied via `psql` |
| **Knowledge Assistant** | — | ✅ | Compound AI API |
| **Multi-Agent Supervisor** | — | ✅ | Compound AI API |

## Prerequisites

```bash
# Databricks CLI (v0.239.0+)
databricks --version

# Verify auth
databricks auth env
```

Before deploying, edit `databricks.yml` and replace the placeholder values:

| Variable | Where to set | Example |
|---|---|---|
| `catalog` | `databricks.yml` (variables) | `main` |
| `warehouse_id` | `databricks.yml` (variables) | your SQL Warehouse id |
| `UC_CATALOG` | `src/app/app.yaml` (env) | same as `catalog` |
| `GOVERNANCE_SCHEMA` | `src/app/app.yaml` (env) | `securities_governance` |
| Dashboard URLs | `src/app/index.html` | your published dashboard URLs |
| `MLFLOW_EXPERIMENT_PATH` | env var (optional) | `/Shared/securities-governance-eval` |

## Deployment

### Phase 1: DAB deploy (Schema, Volumes, App)

```bash
cd bundle/

# 1. Validate
databricks bundle validate -t dev

# 2. Deploy (Schema + Volumes + App)
databricks bundle deploy -t dev

# 3. Start the app (first run)
databricks bundle run governance_app -t dev
```

### Phase 2: Post-deploy (Lakebase, KA, MAS)

```bash
# Run all post-deploy steps
python src/scripts/post_deploy.py --target dev

# Or run individual steps
python src/scripts/post_deploy.py -t dev --steps tables
python src/scripts/post_deploy.py -t dev --steps pdfs
python src/scripts/post_deploy.py -t dev --steps lakebase
python src/scripts/post_deploy.py -t dev --steps ka
python src/scripts/post_deploy.py -t dev --steps mas
```

### Phase 3: Lakebase DDL (psql)

```bash
# Obtain an OAuth token for the Lakebase instance
TOKEN=$(databricks api POST /api/2.0/lakebase/credentials \
  --json '{"instance_names":["sec-governance-dev-lb"]}' | jq -r '.oauth_token')

# Connect with psql and apply DDL
PGPASSWORD=$TOKEN psql \
  "host=<DNS> dbname=databricks_postgres user=<SP_CLIENT_ID> sslmode=require" \
  -f src/scripts/lakebase_schema.sql
```

### Phase 4: Load data (Spark)

```bash
# Run via Claude Code / AI Dev Kit:
#   "Load the JSON files in src/data/ into Delta tables"
# Or in a notebook:
#   df = spark.read.json('/Volumes/<your-catalog>/securities_governance_dev/raw_data/_setup/customer_master.json')
#   df.write.mode('overwrite').saveAsTable('<your-catalog>.securities_governance_dev.customer_master')
```

### Phase 5: Update app env vars

After Lakebase is provisioned, update `LAKEBASE_PG_DNS` in `src/app/app.yaml` with the real DNS, then redeploy:

```bash
# After editing app.yaml
databricks bundle deploy -t dev
databricks bundle run governance_app -t dev
```

## Production deploy

```bash
# Deploy to prod
databricks bundle deploy -t prod
databricks bundle run governance_app -t prod
python src/scripts/post_deploy.py --target prod
```

## Environment differences

| Setting | dev | prod |
|---|---|---|
| Schema | `securities_governance_dev` | `securities_governance` |
| Lakebase | `sec-governance-dev-lb` | `sec-governance-lakebase` |
| KA | `Securities_Governance_Checker_Dev` | `Securities_Governance_Checker` |
| MAS | `Securities_Governance_Supervisor_Dev` | `Securities_Governance_Supervisor` |
| LLM (analysis) | `databricks-claude-sonnet-4` | `az_openai_gpt4o` |
| LLM (evaluation) | `databricks-claude-sonnet-4` | `databricks-claude-opus-4-7` |

## Cleanup

```bash
# Tear down the dev environment
databricks bundle destroy -t dev --auto-approve

# ⚠️  `bundle destroy` only removes Schema / Volumes / App.
#     Lakebase / KA / MAS must be deleted manually.
```

## License

MIT
