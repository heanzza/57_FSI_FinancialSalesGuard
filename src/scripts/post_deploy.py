"""
証券営業ガバナンスチェッカー — Post-Deploy Script
=================================================
DAB でカバーできないリソースを Databricks REST API で作成する。

対象:
  1. Delta テーブル作成 + データ投入
  2. Lakebase インスタンス作成 + Sync Pipeline + DDL
  3. Knowledge Assistant (KA) 作成
  4. Multi-Agent Supervisor (MAS) 作成

使い方:
  # 環境変数で認証
  export DATABRICKS_HOST=https://your-workspace.cloud.databricks.com
  export DATABRICKS_TOKEN=dapi...

  # Dev環境
  python src/scripts/post_deploy.py --target dev

  # Prod環境
  python src/scripts/post_deploy.py --target prod

  # 特定ステップのみ
  python src/scripts/post_deploy.py --target dev --steps tables,lakebase,ka,mas
"""

import argparse
import json
import os
import sys
import time
import subprocess
from pathlib import Path

# ============================================================
# Configuration per target
# Override via env vars (UC_CATALOG, WAREHOUSE_ID) or edit defaults below.
# ============================================================
import os

_CATALOG = os.environ.get("UC_CATALOG", "<your-catalog>")
_WAREHOUSE_ID = os.environ.get("WAREHOUSE_ID", "<your-warehouse-id>")

CONFIGS = {
    "dev": {
        "catalog": _CATALOG,
        "schema": "securities_governance_dev",
        "warehouse_id": _WAREHOUSE_ID,
        "lakebase_instance": "sec-governance-dev-lb",
        "lakebase_capacity": "CU_1",
        "lakebase_database": "databricks_postgres",
        "ka_name": "Securities_Governance_Checker_Dev",
        "mas_name": "Securities_Governance_Supervisor_Dev",
        "serving_endpoint": "databricks-claude-sonnet-4",
    },
    "prod": {
        "catalog": _CATALOG,
        "schema": "securities_governance",
        "warehouse_id": _WAREHOUSE_ID,
        "lakebase_instance": "sec-governance-lakebase",
        "lakebase_capacity": "CU_1",
        "lakebase_database": "databricks_postgres",
        "ka_name": "Securities_Governance_Checker",
        "mas_name": "Securities_Governance_Supervisor",
        "serving_endpoint": "az_openai_gpt4o",
    },
}

# ============================================================
# Helper: Databricks API call via CLI
# ============================================================
def db_api(method: str, endpoint: str, body: dict = None) -> dict:
    """Call Databricks REST API via databricks CLI."""
    cmd = ["databricks", "api", method, endpoint]
    if body:
        cmd += ["--json", json.dumps(body)]
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        print(f"  ❌ API error: {result.stderr.strip()}")
        return {"error": result.stderr.strip()}
    try:
        return json.loads(result.stdout) if result.stdout.strip() else {}
    except json.JSONDecodeError:
        return {"raw": result.stdout}


def db_sql(sql: str, warehouse_id: str) -> None:
    """Execute SQL via databricks CLI."""
    result = subprocess.run(
        ["databricks", "sql", "execute", "--warehouse-id", warehouse_id, "--sql", sql],
        capture_output=True, text=True,
    )
    if result.returncode != 0:
        print(f"  ⚠️  SQL warning: {result.stderr.strip()[:200]}")


# ============================================================
# Step 1: Delta Tables + Data
# ============================================================
def create_tables_and_data(cfg: dict):
    """Create Delta tables and insert master data."""
    cat, sch, wh = cfg["catalog"], cfg["schema"], cfg["warehouse_id"]
    print(f"\n{'='*60}")
    print(f"Step 1: Delta テーブル作成 + データ投入")
    print(f"{'='*60}")

    # Schema + Volume (should already exist from DAB deploy, but idempotent)
    db_sql(f"CREATE SCHEMA IF NOT EXISTS {cat}.{sch}", wh)
    db_sql(f"CREATE VOLUME IF NOT EXISTS {cat}.{sch}.raw_data", wh)
    db_sql(f"CREATE VOLUME IF NOT EXISTS {cat}.{sch}.governance_docs", wh)

    # Load data from JSON exports
    data_dir = Path(__file__).parent.parent / "data"
    for table_name in ["customer_master", "product_master", "governance_rules"]:
        json_file = data_dir / f"{table_name}.json"
        ddl_file = data_dir / f"{table_name}_ddl.sql"

        if ddl_file.exists():
            print(f"  Creating table: {table_name}")
            ddl = ddl_file.read_text().replace(
                f"{cfg['catalog']}.securities_governance_dev",
                f"{cat}.{sch}"
            ).replace(
                f"{cfg['catalog']}.securities_governance",
                f"{cat}.{sch}"
            )
            db_sql(ddl, wh)

        if json_file.exists():
            print(f"  Uploading data: {table_name}")
            # Upload JSON to volume, then COPY INTO
            vol_path = f"/Volumes/{cat}/{sch}/raw_data/_setup/{table_name}.json"
            subprocess.run(
                ["databricks", "fs", "cp", str(json_file), vol_path, "--overwrite"],
                capture_output=True, text=True,
            )
            print(f"  ✅ {table_name} data uploaded to volume")

    # Empty tables
    for tbl in ["governance_check_log", "evaluation_feedback"]:
        ddl_file = data_dir / f"{tbl}_ddl.sql"
        if ddl_file.exists():
            ddl = ddl_file.read_text().replace(
                f"{cfg['catalog']}.securities_governance_dev", f"{cat}.{sch}"
            ).replace(
                f"{cfg['catalog']}.securities_governance", f"{cat}.{sch}"
            )
            db_sql(ddl, wh)
            print(f"  ✅ {tbl} (empty table)")

    # Grants
    db_sql(f"GRANT ALL PRIVILEGES ON SCHEMA {cat}.{sch} TO `account users`", wh)
    for tbl in ["customer_master", "product_master", "governance_rules",
                "governance_check_log", "evaluation_feedback"]:
        db_sql(f"GRANT ALL PRIVILEGES ON TABLE {cat}.{sch}.{tbl} TO `account users`", wh)

    print("  ✅ テーブル作成 + 権限付与完了")
    print("  ⚠️  データ投入は Spark (execute_code) で実行してください:")
    print(f"     Volume path: /Volumes/{cat}/{sch}/raw_data/_setup/")


# ============================================================
# Step 2: Lakebase Instance + Sync + DDL
# ============================================================
def create_lakebase(cfg: dict):
    """Create Lakebase instance, sync pipelines, and direct tables."""
    cat, sch = cfg["catalog"], cfg["schema"]
    instance = cfg["lakebase_instance"]
    capacity = cfg["lakebase_capacity"]
    db_name = cfg["lakebase_database"]

    print(f"\n{'='*60}")
    print(f"Step 2: Lakebase インスタンス作成")
    print(f"  Instance: {instance} ({capacity})")
    print(f"{'='*60}")

    # 2a. Create Lakebase instance
    print("  Creating Lakebase instance...")
    resp = db_api("POST", "/api/2.0/lakebase/instances", {
        "name": instance,
        "capacity": capacity,
    })
    if "error" in resp and "already exists" not in str(resp.get("error", "")):
        # Try GET to check if it exists
        resp = db_api("GET", f"/api/2.0/lakebase/instances/{instance}")

    if resp.get("dns_name"):
        dns = resp["dns_name"]
        print(f"  ✅ Instance ready: {dns}")
    else:
        print(f"  ⏳ Instance creating... (check status manually)")
        print(f"     databricks api GET /api/2.0/lakebase/instances/{instance}")
        dns = None

    # 2b. Wait for instance to be AVAILABLE
    if dns is None:
        print("  Waiting for Lakebase instance (up to 5 min)...")
        for i in range(30):
            time.sleep(10)
            resp = db_api("GET", f"/api/2.0/lakebase/instances/{instance}")
            state = resp.get("state", "UNKNOWN")
            print(f"    [{i*10}s] State: {state}")
            if state == "AVAILABLE":
                dns = resp.get("dns_name")
                break
        if dns is None:
            print("  ⚠️  Timeout — Lakebase instance not yet ready")
            print("     Continue with 'python post_deploy.py --steps lakebase_sync,lakebase_ddl'")
            return

    # 2c. Create Sync Pipelines (Delta → Lakebase)
    print("\n  Creating sync pipelines...")
    lakebase_uc_cat = instance.replace("-", "_")
    sync_tables = ["customer_master", "product_master", "governance_rules"]

    for tbl in sync_tables:
        print(f"    Syncing: {tbl}")
        # Create synced table via API
        resp = db_api("POST", "/api/2.0/unity-catalog/tables", {
            "catalog_name": lakebase_uc_cat,
            "schema_name": "public",
            "name": tbl,
            "table_type": "SYNCED",
            "data_source_format": "UNITY_CATALOG",
            "columns": [],  # Inherited from source
            "properties": {
                "source_table": f"{cat}.{sch}.{tbl}",
                "scheduling_policy": "TRIGGERED",
            },
        })
        if "error" not in resp:
            print(f"    ✅ {tbl} sync created")
        else:
            print(f"    ⚠️  {tbl}: {str(resp.get('error',''))[:100]}")

    # 2d. Direct tables (DDL via psql or manual)
    print("\n  ℹ️  Direct tables (governance_check_log, evaluation_feedback) need")
    print("     psql or Claude Code to create on Lakebase.")
    print("     DDL file: src/scripts/lakebase_schema.sql")

    # Save DNS for app.yaml reference
    print(f"\n  📝 Lakebase DNS: {dns}")
    print(f"     Update src/app/app.yaml with:")
    print(f"       LAKEBASE_INSTANCE_NAME: {instance}")
    print(f"       LAKEBASE_DATABASE_NAME: {db_name}")
    print(f"       LAKEBASE_PG_DNS: {dns}")


# ============================================================
# Step 3: Knowledge Assistant
# ============================================================
def create_ka(cfg: dict):
    """Create Knowledge Assistant from governance_docs volume."""
    cat, sch = cfg["catalog"], cfg["schema"]
    ka_name = cfg["ka_name"]

    print(f"\n{'='*60}")
    print(f"Step 3: Knowledge Assistant 作成")
    print(f"  Name: {ka_name}")
    print(f"  Source: /Volumes/{cat}/{sch}/governance_docs")
    print(f"{'='*60}")

    # Check if KA already exists
    resp = db_api("GET", "/api/2.0/serving-endpoints")
    existing_kas = [
        ep for ep in resp.get("endpoints", [])
        if ka_name.lower().replace("_", "-") in ep.get("name", "").lower()
    ]
    if existing_kas:
        print(f"  ℹ️  KA endpoint may already exist: {existing_kas[0].get('name')}")

    # Create KA via Compound AI API
    resp = db_api("POST", "/api/2.0/compound-ai/tiles", {
        "name": ka_name,
        "tile_type": "KNOWLEDGE_ASSISTANT",
        "description": cfg.get("ka_description",
            "JSDA 2025ハンドブックに基づく証券営業ガバナンスチェック"),
        "instructions": cfg.get("ka_instructions",
            "日本証券業協会（JSDA）の規則に基づいて、証券営業における法令違反・ガバナンス違反を検出してください。"),
        "knowledge_sources": [{
            "type": "VOLUME",
            "volume_path": f"/Volumes/{cat}/{sch}/governance_docs",
        }],
    })

    if resp.get("tile_id"):
        tile_id = resp["tile_id"]
        print(f"  ✅ KA created: tile_id = {tile_id}")
        print(f"     Endpoint provisioning... (1-3 min)")
        return tile_id
    elif "error" in resp:
        print(f"  ⚠️  KA creation error: {str(resp['error'])[:200]}")
        print("     手動で Claude Code から作成してください:")
        print(f'     「{ka_name} という KA を /Volumes/{cat}/{sch}/governance_docs から作成して」')
    return None


# ============================================================
# Step 4: Multi-Agent Supervisor (MAS)
# ============================================================
def create_mas(cfg: dict, ka_tile_id: str = None):
    """Create MAS with KA as sub-agent."""
    mas_name = cfg["mas_name"]

    print(f"\n{'='*60}")
    print(f"Step 4: Multi-Agent Supervisor 作成")
    print(f"  Name: {mas_name}")
    print(f"{'='*60}")

    if not ka_tile_id:
        print("  ⚠️  KA tile_id が不明です。")
        print("     KA 作成後に手動で MAS を作成してください:")
        print(f'     Claude Code: 「{mas_name} を作成して、governance_knowledge エージェントに KA を登録して」')
        return None

    resp = db_api("POST", "/api/2.0/compound-ai/tiles", {
        "name": mas_name,
        "tile_type": "MULTI_AGENT_SUPERVISOR",
        "description": "証券営業ガバナンスチェックのための統合AIスーパーバイザー",
        "instructions": cfg.get("mas_instructions",
            "証券営業の規制・コンプライアンスに関する質問は governance_knowledge エージェントにルーティングしてください。"),
        "agents": [{
            "name": "governance_knowledge",
            "description": "JSDA規則に基づくガバナンス知識検索",
            "ka_tile_id": ka_tile_id,
        }],
    })

    if resp.get("tile_id"):
        tile_id = resp["tile_id"]
        print(f"  ✅ MAS created: tile_id = {tile_id}")
        return tile_id
    elif "error" in resp:
        print(f"  ⚠️  MAS creation error: {str(resp['error'])[:200]}")
        print("     手動で Claude Code から作成してください。")
    return None


# ============================================================
# Step 5: Upload PDF to governance_docs volume
# ============================================================
def upload_pdfs(cfg: dict):
    """Upload JSDA handbook PDF to governance_docs volume."""
    cat, sch = cfg["catalog"], cfg["schema"]
    vol_path = f"/Volumes/{cat}/{sch}/governance_docs"

    print(f"\n{'='*60}")
    print(f"Step 5: PDF アップロード → {vol_path}")
    print(f"{'='*60}")

    pdf_dir = Path(__file__).parent.parent / "data"
    pdfs = list(pdf_dir.glob("*.pdf"))
    if not pdfs:
        # Also check backup volume-files
        backup_dir = Path(__file__).parent.parent.parent.parent / "backup_20260426" / "volume-files"
        if backup_dir.exists():
            pdfs = list(backup_dir.glob("*.pdf"))

    if not pdfs:
        print("  ⚠️  PDF ファイルが見つかりません")
        print(f"     src/data/ に PDF を配置してから再実行してください")
        return

    for pdf in pdfs:
        print(f"  Uploading: {pdf.name}")
        result = subprocess.run(
            ["databricks", "fs", "cp", str(pdf), f"{vol_path}/{pdf.name}", "--overwrite"],
            capture_output=True, text=True,
        )
        if result.returncode == 0:
            print(f"  ✅ {pdf.name}")
        else:
            print(f"  ❌ {pdf.name}: {result.stderr.strip()[:100]}")


# ============================================================
# Main
# ============================================================
def main():
    parser = argparse.ArgumentParser(description="Post-deploy setup for securities governance app")
    parser.add_argument("--target", "-t", choices=["dev", "prod"], default="dev",
                        help="Deployment target (default: dev)")
    parser.add_argument("--steps", "-s", default="all",
                        help="Comma-separated steps: tables,pdfs,lakebase,ka,mas,all (default: all)")
    args = parser.parse_args()

    cfg = CONFIGS[args.target]
    steps = args.steps.split(",") if args.steps != "all" else ["tables", "pdfs", "lakebase", "ka", "mas"]

    print("=" * 60)
    print(f" 証券営業ガバナンスチェッカー — Post-Deploy Setup")
    print(f" Target: {args.target}")
    print(f" Catalog: {cfg['catalog']}.{cfg['schema']}")
    print(f" Steps: {', '.join(steps)}")
    print("=" * 60)

    ka_tile_id = None

    if "tables" in steps:
        create_tables_and_data(cfg)

    if "pdfs" in steps:
        upload_pdfs(cfg)

    if "lakebase" in steps:
        create_lakebase(cfg)

    if "ka" in steps:
        ka_tile_id = create_ka(cfg)

    if "mas" in steps:
        create_mas(cfg, ka_tile_id)

    print(f"\n{'='*60}")
    print(" 🎉 Post-deploy setup 完了!")
    print(f"{'='*60}")
    print("\n次のステップ:")
    print("  1. Spark で JSON → Delta テーブルにデータ投入")
    print("  2. Lakebase direct tables を psql で作成")
    print("  3. databricks bundle run governance_app  # App 起動")
    print("  4. KA/MAS の endpoint が ONLINE になるまで待機 (1-3 min)")


if __name__ == "__main__":
    main()
