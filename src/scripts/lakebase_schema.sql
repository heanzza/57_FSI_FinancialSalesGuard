-- ============================================================
-- Lakebase PostgreSQL — Direct Tables + Indexes
-- ============================================================
-- Synced tables (customer_master, product_master, governance_rules)
-- are auto-created by Lakebase Sync Pipelines. This file covers
-- only DIRECT tables and indexes.
--
-- Execute via psql:
--   export PGPASSWORD=$(databricks api POST /api/2.0/lakebase/credentials \
--     --json '{"instance_names":["<instance>"]}' | jq -r '.oauth_token')
--   psql "host=<dns> dbname=databricks_postgres user=<sp_client_id> sslmode=require" \
--     -f lakebase_schema.sql
-- ============================================================

-- ── Direct Tables ──

CREATE TABLE IF NOT EXISTS public.governance_check_log (
    check_id TEXT PRIMARY KEY,
    check_timestamp TIMESTAMPTZ DEFAULT NOW(),
    source TEXT DEFAULT 'app',
    scenario_name TEXT,
    customer_id TEXT,
    customer_name TEXT,
    product_id TEXT,
    conversation_text TEXT,
    compliance_score INTEGER,
    violation_count INTEGER,
    warning_count INTEGER,
    violations TEXT,
    warnings TEXT,
    summary TEXT,
    raw_response TEXT,
    audio_file TEXT
);

CREATE TABLE IF NOT EXISTS public.evaluation_feedback (
    feedback_id TEXT PRIMARY KEY,
    check_id TEXT,
    feedback_type TEXT,
    feedback_comment TEXT,
    eval_governance_score INTEGER,
    eval_news_score INTEGER,
    eval_proposal_score INTEGER,
    eval_avg_score NUMERIC,
    improvement_suggestion TEXT,
    scenario_name TEXT,
    customer_name TEXT,
    created_at TIMESTAMPTZ DEFAULT NOW()
);

-- ── Indexes ──

CREATE EXTENSION IF NOT EXISTS pg_trgm;

CREATE INDEX IF NOT EXISTS idx_customer_name_trgm
    ON public.customer_master USING GIN (customer_name gin_trgm_ops);

CREATE INDEX IF NOT EXISTS idx_check_log_timestamp
    ON public.governance_check_log (check_timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_eval_feedback_created
    ON public.evaluation_feedback (created_at DESC);

-- ── Permissions ──

GRANT ALL ON ALL TABLES IN SCHEMA public TO PUBLIC;
GRANT ALL ON ALL SEQUENCES IN SCHEMA public TO PUBLIC;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON TABLES TO PUBLIC;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON SEQUENCES TO PUBLIC;
