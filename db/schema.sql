-- ============================================================================
-- Conduit — PostgreSQL Schema (DDL)
-- Phase 2: Pipeline Runs, Transform Stages, Column-Level Lineage
--
-- Requirements:
--   - PostgreSQL 15+
--   - UUID generation via gen_random_uuid()
--   - Optimistic concurrency control on pipeline_runs
--   - Composite B-Tree indexes for recursive CTE traversal (< 10ms)
-- ============================================================================

BEGIN;

-- ==========================================================================
-- Extensions
-- ==========================================================================
CREATE EXTENSION IF NOT EXISTS "pgcrypto";  -- gen_random_uuid() fallback

-- ==========================================================================
-- ENUM: Pipeline Run Status
-- ==========================================================================
DO $$ BEGIN
    CREATE TYPE pipeline_status AS ENUM (
        'pending',
        'running',
        'completed',
        'failed',
        'cancelled'
    );
EXCEPTION
    WHEN duplicate_object THEN NULL;
END $$;

-- ==========================================================================
-- TABLE: pipeline_runs
-- ==========================================================================
CREATE TABLE IF NOT EXISTS pipeline_runs (
    id              UUID            PRIMARY KEY DEFAULT gen_random_uuid(),
    name            TEXT            NOT NULL,
    status          pipeline_status NOT NULL DEFAULT 'pending',
    version         INT             NOT NULL DEFAULT 1,  -- Optimistic Concurrency Control
    total_records   BIGINT          NOT NULL DEFAULT 0,
    total_duration  INTERVAL,
    error_message   TEXT,
    metadata        JSONB           DEFAULT '{}',
    created_at      TIMESTAMPTZ     NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ     NOT NULL DEFAULT now()
);

-- Index for listing runs by status (operational queries).
CREATE INDEX IF NOT EXISTS idx_runs_status_created
    ON pipeline_runs (status, created_at DESC);

-- ==========================================================================
-- TABLE: transform_stages
-- ==========================================================================
CREATE TABLE IF NOT EXISTS transform_stages (
    id                  UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id              UUID        NOT NULL REFERENCES pipeline_runs(id) ON DELETE CASCADE,
    stage_id            TEXT        NOT NULL,   -- logical ID from DAG ("source", "transform", etc.)
    stage_name          TEXT        NOT NULL,   -- human-readable name
    records_processed   BIGINT      NOT NULL DEFAULT 0,
    duration_ms         BIGINT      NOT NULL DEFAULT 0,   -- microseconds for precision
    ordinal             INT         NOT NULL DEFAULT 0,    -- topological position
    error_message       TEXT,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),

    -- A stage_id is unique within a run.
    CONSTRAINT uq_stage_per_run UNIQUE (run_id, stage_id)
);

-- Fast lookup by run + ordering.
CREATE INDEX IF NOT EXISTS idx_stages_run_ordinal
    ON transform_stages (run_id, ordinal);

-- ==========================================================================
-- TABLE: column_lineage
--
-- Directed graph: source_column → target_column within a pipeline run.
-- Each row = one edge in the lineage graph.
-- ==========================================================================
CREATE TABLE IF NOT EXISTS column_lineage (
    id              UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id          UUID        NOT NULL REFERENCES pipeline_runs(id) ON DELETE CASCADE,
    source_stage    TEXT        NOT NULL,
    source_column   TEXT        NOT NULL,
    target_stage    TEXT        NOT NULL,
    target_column   TEXT        NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),

    -- Prevent duplicate edges within a run.
    CONSTRAINT uq_lineage_edge UNIQUE (run_id, source_stage, source_column, target_stage, target_column)
);

-- ---------------------------------------------------------------------------
-- CRITICAL INDEXES for Recursive CTE Traversal
-- ---------------------------------------------------------------------------

-- Backward traversal (trace output → origins):
-- The CTE starts from (run_id, target_stage, target_column) and walks backward.
CREATE INDEX IF NOT EXISTS idx_lineage_backward
    ON column_lineage (run_id, target_stage, target_column)
    INCLUDE (source_stage, source_column);

-- Forward traversal (trace input → outputs):
-- Used for "what does this source column affect?" queries.
CREATE INDEX IF NOT EXISTS idx_lineage_forward
    ON column_lineage (run_id, source_stage, source_column)
    INCLUDE (target_stage, target_column);

-- ==========================================================================
-- TRIGGER: Auto-update updated_at on pipeline_runs
-- ==========================================================================
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = now();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_pipeline_runs_updated_at ON pipeline_runs;
CREATE TRIGGER trg_pipeline_runs_updated_at
    BEFORE UPDATE ON pipeline_runs
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();

COMMIT;
