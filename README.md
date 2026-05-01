# 証券営業ガバナンスチェッカー — Databricks Asset Bundle

## アーキテクチャ

```
bundle/
├── databricks.yml              ← メイン設定 + targets (dev/prod)
├── resources/
│   ├── uc_resources.yml        ← Schema, Volumes (宣言的)
│   └── app.yml                 ← Databricks App (宣言的)
└── src/
    ├── app/                    ← アプリソースコード
    │   ├── app.py              ← FastAPI バックエンド
    │   ├── index.html          ← SPA フロントエンド
    │   ├── app.yaml            ← App 環境変数設定
    │   └── requirements.txt    ← Python 依存関係
    ├── data/                   ← マスターデータ + PDF
    │   ├── customer_master.json / _ddl.sql
    │   ├── product_master.json / _ddl.sql
    │   ├── governance_rules.json / _ddl.sql
    │   └── jsda_2025handbook.pdf
    └── scripts/
        ├── post_deploy.py      ← DAB外リソース作成スクリプト
        └── lakebase_schema.sql ← Lakebase DDL
```

## リソースのカバレッジ

| リソース | DAB (宣言的) | post_deploy.py | 備考 |
|----------|:---:|:---:|------|
| Schema + Grants | ✅ | — | `resources/uc_resources.yml` |
| Volumes (raw_data, governance_docs) | ✅ | — | `resources/uc_resources.yml` |
| Databricks App | ✅ | — | `resources/app.yml` |
| Delta テーブル (DDL) | — | ✅ | DAB は `databricks_sql_table` 未サポート |
| Delta テーブル (データ投入) | — | ✅ | Spark execute_code で投入 |
| PDF アップロード | — | ✅ | governance_docs volume |
| **Lakebase インスタンス** | — | ✅ | REST API 経由 |
| **Lakebase Sync Pipeline** | — | ✅ | REST API 経由 |
| **Lakebase Direct Tables + Index** | — | ✅ | psql で DDL 実行 |
| **Knowledge Assistant** | — | ✅ | Compound AI API |
| **Multi-Agent Supervisor** | — | ✅ | Compound AI API |

## 前提条件

```bash
# Databricks CLI (v0.239.0+)
databricks --version

# 認証確認
databricks auth env
```

## デプロイ手順

### Phase 1: DAB デプロイ (Schema, Volumes, App)

```bash
cd bundle/

# 1. Validate
databricks bundle validate -t dev

# 2. Deploy (Schema + Volumes + App定義)
databricks bundle deploy -t dev

# 3. App 起動 (初回)
databricks bundle run governance_app -t dev
```

### Phase 2: Post-Deploy (Lakebase, KA, MAS)

```bash
# 全ステップ実行
python src/scripts/post_deploy.py --target dev

# または個別ステップ
python src/scripts/post_deploy.py -t dev --steps tables
python src/scripts/post_deploy.py -t dev --steps pdfs
python src/scripts/post_deploy.py -t dev --steps lakebase
python src/scripts/post_deploy.py -t dev --steps ka
python src/scripts/post_deploy.py -t dev --steps mas
```

### Phase 3: Lakebase DDL (psql)

```bash
# OAuth トークン取得
TOKEN=$(databricks api POST /api/2.0/lakebase/credentials \
  --json '{"instance_names":["sec-governance-dev-lb"]}' | jq -r '.oauth_token')

# psql 接続 + DDL 実行
PGPASSWORD=$TOKEN psql \
  "host=<DNS> dbname=databricks_postgres user=<SP_CLIENT_ID> sslmode=require" \
  -f src/scripts/lakebase_schema.sql
```

### Phase 4: データ投入 (Spark)

```bash
# Claude Code / AI Dev Kit で実行:
# 「src/data/ の JSON ファイルを Delta テーブルにロードしてください」
# または Notebook で:
#   df = spark.read.json('/Volumes/<your-catalog>/securities_governance_dev/raw_data/_setup/customer_master.json')
#   df.write.mode('overwrite').saveAsTable('<your-catalog>.securities_governance_dev.customer_master')
```

### Phase 5: App 環境変数更新

Lakebase 作成後、`src/app/app.yaml` の `LAKEBASE_PG_DNS` を実際の DNS に更新し再デプロイ:

```bash
# app.yaml を更新後
databricks bundle deploy -t dev
databricks bundle run governance_app -t dev
```

## 本番デプロイ

```bash
# Prod 環境にデプロイ
databricks bundle deploy -t prod
databricks bundle run governance_app -t prod
python src/scripts/post_deploy.py --target prod
```

## 環境間の差異

| 設定 | dev | prod |
|------|-----|------|
| Schema | `securities_governance_dev` | `securities_governance` |
| Lakebase | `sec-governance-dev-lb` | `sec-governance-lakebase` |
| KA | `Securities_Governance_Checker_Dev` | `Securities_Governance_Checker` |
| MAS | `Securities_Governance_Supervisor_Dev` | `Securities_Governance_Supervisor` |
| LLM (分析) | `databricks-claude-sonnet-4` | `az_openai_gpt4o` |
| LLM (評価) | `databricks-claude-sonnet-4` | `databricks-claude-opus-4-7` |

## クリーンアップ

```bash
# Dev環境を削除
databricks bundle destroy -t dev --auto-approve

# ⚠️  DAB destroy は Schema/Volume/App のみ削除
# Lakebase/KA/MAS は手動で削除が必要
```
