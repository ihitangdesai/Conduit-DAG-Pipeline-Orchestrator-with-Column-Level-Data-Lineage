package store

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PgRepository implements Repository using pgx and PostgreSQL.
type PgRepository struct {
	pool *pgxpool.Pool
}

// NewPgRepository creates a new PostgreSQL-backed repository.
// connString is a PostgreSQL connection URL, e.g.:
//
//	"postgres://conduit:pass@localhost:5432/conduit?sslmode=disable"
func NewPgRepository(ctx context.Context, connString string) (*PgRepository, error) {
	config, err := pgxpool.ParseConfig(connString)
	if err != nil {
		return nil, fmt.Errorf("parse connection string: %w", err)
	}

	// Pool defaults: min 2, max 10 connections.
	if config.MaxConns == 0 {
		config.MaxConns = 10
	}
	if config.MinConns == 0 {
		config.MinConns = 2
	}

	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("create connection pool: %w", err)
	}

	// Verify connectivity.
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping database: %w", err)
	}

	return &PgRepository{pool: pool}, nil
}

// Close releases the connection pool.
func (r *PgRepository) Close() {
	r.pool.Close()
}

// ---------------------------------------------------------------------------
// Pipeline Runs
// ---------------------------------------------------------------------------

const createRunSQL = `
	INSERT INTO pipeline_runs (name, status, version)
	VALUES ($1, 'pending', 1)
	RETURNING id, name, status, version, total_records, 
	          COALESCE(total_duration, '0'::INTERVAL),
	          error_message, created_at, updated_at
`

func (r *PgRepository) CreateRun(ctx context.Context, name string) (PipelineRunRow, error) {
	var row PipelineRunRow
	err := r.pool.QueryRow(ctx, createRunSQL, name).Scan(
		&row.ID, &row.Name, &row.Status, &row.Version,
		&row.TotalRecords, &row.TotalDuration,
		&row.ErrorMessage, &row.CreatedAt, &row.UpdatedAt,
	)
	if err != nil {
		return PipelineRunRow{}, fmt.Errorf("create run: %w", err)
	}
	return row, nil
}

const getRunSQL = `
	SELECT id, name, status, version, total_records,
	       COALESCE(total_duration, '0'::INTERVAL),
	       error_message, created_at, updated_at
	FROM pipeline_runs WHERE id = $1
`

func (r *PgRepository) GetRun(ctx context.Context, runID string) (PipelineRunRow, error) {
	var row PipelineRunRow
	err := r.pool.QueryRow(ctx, getRunSQL, runID).Scan(
		&row.ID, &row.Name, &row.Status, &row.Version,
		&row.TotalRecords, &row.TotalDuration,
		&row.ErrorMessage, &row.CreatedAt, &row.UpdatedAt,
	)
	if err != nil {
		if err == pgx.ErrNoRows {
			return PipelineRunRow{}, ErrNotFound
		}
		return PipelineRunRow{}, fmt.Errorf("get run: %w", err)
	}
	return row, nil
}

const updateRunStatusSQL = `
	UPDATE pipeline_runs
	SET status = $2, version = version + 1,
	    error_message = $4, total_records = $5,
	    total_duration = $6::INTERVAL
	WHERE id = $1 AND version = $3
`

func (r *PgRepository) UpdateRunStatus(ctx context.Context, params UpdateRunStatusParams) error {
	tag, err := r.pool.Exec(ctx, updateRunStatusSQL,
		params.RunID, params.NewStatus, params.ExpectedVersion,
		params.ErrorMessage, params.TotalRecords, params.TotalDuration,
	)
	if err != nil {
		return fmt.Errorf("update run status: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrOptimisticLock
	}
	return nil
}

// ---------------------------------------------------------------------------
// Transform Stages
// ---------------------------------------------------------------------------

const insertStageSQL = `
	INSERT INTO transform_stages (run_id, stage_id, stage_name, records_processed, duration_ms, ordinal, error_message)
	VALUES ($1, $2, $3, $4, $5, $6, $7)
`

func (r *PgRepository) InsertStageResults(ctx context.Context, runID string, stages []StageResultRow) error {
	batch := &pgx.Batch{}
	for _, s := range stages {
		batch.Queue(insertStageSQL,
			runID, s.StageID, s.StageName,
			s.RecordsProcessed, s.DurationMicros,
			s.Ordinal, s.ErrorMessage,
		)
	}

	br := r.pool.SendBatch(ctx, batch)
	defer br.Close()

	for range stages {
		if _, err := br.Exec(); err != nil {
			return fmt.Errorf("insert stage result: %w", err)
		}
	}
	return nil
}

const getStagesByRunSQL = `
	SELECT id, run_id, stage_id, stage_name, records_processed,
	       duration_ms, ordinal, error_message
	FROM transform_stages
	WHERE run_id = $1
	ORDER BY ordinal
`

func (r *PgRepository) GetStagesByRun(ctx context.Context, runID string) ([]StageResultRow, error) {
	rows, err := r.pool.Query(ctx, getStagesByRunSQL, runID)
	if err != nil {
		return nil, fmt.Errorf("get stages: %w", err)
	}
	defer rows.Close()

	var results []StageResultRow
	for rows.Next() {
		var s StageResultRow
		if err := rows.Scan(
			&s.ID, &s.RunID, &s.StageID, &s.StageName,
			&s.RecordsProcessed, &s.DurationMicros,
			&s.Ordinal, &s.ErrorMessage,
		); err != nil {
			return nil, fmt.Errorf("scan stage: %w", err)
		}
		results = append(results, s)
	}
	return results, rows.Err()
}

// ---------------------------------------------------------------------------
// Column Lineage — COPY Protocol Batch Insert
// ---------------------------------------------------------------------------

// InsertLineageBatch uses PostgreSQL's COPY protocol via pgx.CopyFrom for
// maximum insert throughput. This is ~10x faster than batched INSERTs for
// large volumes (100K+ edges).
func (r *PgRepository) InsertLineageBatch(ctx context.Context, runID string, edges []LineageEdgeRow) error {
	if len(edges) == 0 {
		return nil
	}

	columns := []string{"run_id", "source_stage", "source_column", "target_stage", "target_column"}

	copyCount, err := r.pool.CopyFrom(
		ctx,
		pgx.Identifier{"column_lineage"},
		columns,
		&lineageCopySource{runID: runID, edges: edges},
	)
	if err != nil {
		return fmt.Errorf("copy lineage batch (%d edges): %w", len(edges), err)
	}
	if int(copyCount) != len(edges) {
		return fmt.Errorf("copy lineage: expected %d rows, inserted %d", len(edges), copyCount)
	}

	return nil
}

// lineageCopySource implements pgx.CopyFromSource for streaming lineage
// edges into the COPY protocol without materializing all rows in memory.
type lineageCopySource struct {
	runID  string
	edges  []LineageEdgeRow
	cursor int
}

func (s *lineageCopySource) Next() bool {
	return s.cursor < len(s.edges)
}

func (s *lineageCopySource) Values() ([]any, error) {
	e := s.edges[s.cursor]
	s.cursor++
	return []any{
		s.runID,
		e.SourceStage,
		e.SourceColumn,
		e.TargetStage,
		e.TargetColumn,
	}, nil
}

func (s *lineageCopySource) Err() error {
	return nil
}

// ---------------------------------------------------------------------------
// Lineage Traversal — Recursive CTE
// ---------------------------------------------------------------------------

const traceLineageBackwardSQL = `
	WITH RECURSIVE lineage_chain AS (
		SELECT
			cl.id, cl.run_id,
			cl.source_stage, cl.source_column,
			cl.target_stage, cl.target_column,
			1 AS depth
		FROM column_lineage cl
		WHERE cl.run_id = $1
		  AND cl.target_stage = $2
		  AND cl.target_column = $3

		UNION ALL

		SELECT
			cl.id, cl.run_id,
			cl.source_stage, cl.source_column,
			cl.target_stage, cl.target_column,
			lc.depth + 1 AS depth
		FROM column_lineage cl
		INNER JOIN lineage_chain lc
			ON cl.run_id = lc.run_id
		   AND cl.target_stage = lc.source_stage
		   AND cl.target_column = lc.source_column
		WHERE lc.depth < 100
	)
	SELECT DISTINCT id, run_id, source_stage, source_column,
	       target_stage, target_column, depth
	FROM lineage_chain
	ORDER BY depth ASC, target_stage, target_column
`

func (r *PgRepository) TraceLineageBackward(ctx context.Context, runID, targetStage, targetColumn string) ([]LineageEdgeRow, error) {
	return r.queryLineageEdges(ctx, traceLineageBackwardSQL, runID, targetStage, targetColumn)
}

const traceLineageForwardSQL = `
	WITH RECURSIVE lineage_chain AS (
		SELECT
			cl.id, cl.run_id,
			cl.source_stage, cl.source_column,
			cl.target_stage, cl.target_column,
			1 AS depth
		FROM column_lineage cl
		WHERE cl.run_id = $1
		  AND cl.source_stage = $2
		  AND cl.source_column = $3

		UNION ALL

		SELECT
			cl.id, cl.run_id,
			cl.source_stage, cl.source_column,
			cl.target_stage, cl.target_column,
			lc.depth + 1 AS depth
		FROM column_lineage cl
		INNER JOIN lineage_chain lc
			ON cl.run_id = lc.run_id
		   AND cl.source_stage = lc.target_stage
		   AND cl.source_column = lc.target_column
		WHERE lc.depth < 100
	)
	SELECT DISTINCT id, run_id, source_stage, source_column,
	       target_stage, target_column, depth
	FROM lineage_chain
	ORDER BY depth ASC, source_stage, source_column
`

func (r *PgRepository) TraceLineageForward(ctx context.Context, runID, sourceStage, sourceColumn string) ([]LineageEdgeRow, error) {
	return r.queryLineageEdges(ctx, traceLineageForwardSQL, runID, sourceStage, sourceColumn)
}

const getRunLineageSQL = `
	SELECT id, run_id, source_stage, source_column, target_stage, target_column
	FROM column_lineage
	WHERE run_id = $1
	ORDER BY source_stage, source_column, target_stage, target_column
`

func (r *PgRepository) GetRunLineage(ctx context.Context, runID string) ([]LineageEdgeRow, error) {
	rows, err := r.pool.Query(ctx, getRunLineageSQL, runID)
	if err != nil {
		return nil, fmt.Errorf("get run lineage: %w", err)
	}
	defer rows.Close()

	var edges []LineageEdgeRow
	for rows.Next() {
		var e LineageEdgeRow
		if err := rows.Scan(
			&e.ID, &e.RunID, &e.SourceStage, &e.SourceColumn,
			&e.TargetStage, &e.TargetColumn,
		); err != nil {
			return nil, fmt.Errorf("scan lineage: %w", err)
		}
		edges = append(edges, e)
	}
	return edges, rows.Err()
}

// queryLineageEdges is a shared helper for CTE traversal queries.
func (r *PgRepository) queryLineageEdges(ctx context.Context, sql string, args ...any) ([]LineageEdgeRow, error) {
	rows, err := r.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, fmt.Errorf("query lineage: %w", err)
	}
	defer rows.Close()

	var edges []LineageEdgeRow
	for rows.Next() {
		var e LineageEdgeRow
		if err := rows.Scan(
			&e.ID, &e.RunID, &e.SourceStage, &e.SourceColumn,
			&e.TargetStage, &e.TargetColumn, &e.Depth,
		); err != nil {
			return nil, fmt.Errorf("scan lineage edge: %w", err)
		}
		edges = append(edges, e)
	}
	return edges, rows.Err()
}

// Compile-time interface compliance check.
var _ Repository = (*PgRepository)(nil)
