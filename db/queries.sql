-- ============================================================================
-- Conduit — Optimized SQL Queries
-- Phase 2: Lineage Traversal, Pipeline Management
-- ============================================================================

-- ==========================================================================
-- QUERY: Backward Lineage Traversal (Recursive CTE)
--
-- Given an output column (target_stage, target_column) and a run_id,
-- trace backward through the column_lineage graph to find ALL source
-- columns in the derivation chain.
--
-- Performance: Uses idx_lineage_backward covering index.
-- Expected: < 10ms for typical pipeline depths (5-20 levels).
--
-- Parameters:
--   $1 = run_id (UUID)
--   $2 = target_stage (TEXT)  — the stage containing the output column
--   $3 = target_column (TEXT) — the output column to trace
-- ==========================================================================

-- name: TraceLineageBackward :many
WITH RECURSIVE lineage_chain AS (
    -- Base case: find the direct parents of the target column.
    SELECT
        cl.id,
        cl.run_id,
        cl.source_stage,
        cl.source_column,
        cl.target_stage,
        cl.target_column,
        1 AS depth
    FROM column_lineage cl
    WHERE cl.run_id = $1
      AND cl.target_stage = $2
      AND cl.target_column = $3

    UNION ALL

    -- Recursive step: walk backward — the source of the current edge
    -- becomes the target we look up in the next iteration.
    SELECT
        cl.id,
        cl.run_id,
        cl.source_stage,
        cl.source_column,
        cl.target_stage,
        cl.target_column,
        lc.depth + 1 AS depth
    FROM column_lineage cl
    INNER JOIN lineage_chain lc
        ON cl.run_id = lc.run_id
       AND cl.target_stage = lc.source_stage
       AND cl.target_column = lc.source_column
    WHERE lc.depth < 100  -- Safety: prevent infinite recursion
)
SELECT DISTINCT
    id,
    run_id,
    source_stage,
    source_column,
    target_stage,
    target_column,
    depth
FROM lineage_chain
ORDER BY depth ASC, target_stage, target_column;


-- ==========================================================================
-- QUERY: Forward Lineage Traversal (Recursive CTE)
--
-- Given a source column, trace FORWARD to find all columns it affects.
--
-- Parameters:
--   $1 = run_id (UUID)
--   $2 = source_stage (TEXT)
--   $3 = source_column (TEXT)
-- ==========================================================================

-- name: TraceLineageForward :many
WITH RECURSIVE lineage_chain AS (
    SELECT
        cl.id,
        cl.run_id,
        cl.source_stage,
        cl.source_column,
        cl.target_stage,
        cl.target_column,
        1 AS depth
    FROM column_lineage cl
    WHERE cl.run_id = $1
      AND cl.source_stage = $2
      AND cl.source_column = $3

    UNION ALL

    SELECT
        cl.id,
        cl.run_id,
        cl.source_stage,
        cl.source_column,
        cl.target_stage,
        cl.target_column,
        lc.depth + 1 AS depth
    FROM column_lineage cl
    INNER JOIN lineage_chain lc
        ON cl.run_id = lc.run_id
       AND cl.source_stage = lc.target_stage
       AND cl.source_column = lc.target_column
    WHERE lc.depth < 100
)
SELECT DISTINCT
    id,
    run_id,
    source_stage,
    source_column,
    target_stage,
    target_column,
    depth
FROM lineage_chain
ORDER BY depth ASC, source_stage, source_column;


-- ==========================================================================
-- QUERY: Get Full Lineage Graph for a Run
--
-- Parameters:
--   $1 = run_id (UUID)
-- ==========================================================================

-- name: GetRunLineage :many
SELECT
    id,
    run_id,
    source_stage,
    source_column,
    target_stage,
    target_column
FROM column_lineage
WHERE run_id = $1
ORDER BY source_stage, source_column, target_stage, target_column;


-- ==========================================================================
-- QUERY: Optimistic Concurrency Update
--
-- Updates pipeline_runs status only if the version matches.
-- Returns 0 rows if a concurrent update already incremented the version.
--
-- Parameters:
--   $1 = run_id (UUID)
--   $2 = new status (pipeline_status)
--   $3 = expected current version (INT)
--   $4 = error_message (TEXT, nullable)
--   $5 = total_records (BIGINT)
--   $6 = total_duration interval string
-- ==========================================================================

-- name: UpdateRunStatusOCC :execresult
UPDATE pipeline_runs
SET
    status         = $2,
    version        = version + 1,
    error_message  = $4,
    total_records  = $5,
    total_duration = $6::INTERVAL
WHERE id = $1
  AND version = $3;
