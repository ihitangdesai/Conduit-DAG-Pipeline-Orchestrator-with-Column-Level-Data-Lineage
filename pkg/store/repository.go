package store

import (
	"context"
	"errors"
)

// Repository errors.
var (
	// ErrOptimisticLock is returned when an optimistic concurrency control
	// check fails — the row's version has changed since it was read.
	ErrOptimisticLock = errors.New("store: optimistic lock conflict — row was modified concurrently")

	// ErrNotFound is returned when a requested entity does not exist.
	ErrNotFound = errors.New("store: entity not found")
)

// Repository defines the data access contract for Conduit's persistence layer.
//
// All methods accept a context.Context for cancellation and timeout propagation.
// Implementations must be safe for concurrent use by multiple goroutines.
type Repository interface {
	// -----------------------------------------------------------------------
	// Pipeline Runs
	// -----------------------------------------------------------------------

	// CreateRun inserts a new pipeline run record and returns the created row
	// with the generated UUID and default version (1).
	CreateRun(ctx context.Context, name string) (PipelineRunRow, error)

	// GetRun retrieves a pipeline run by ID.
	// Returns ErrNotFound if the run does not exist.
	GetRun(ctx context.Context, runID string) (PipelineRunRow, error)

	// UpdateRunStatus updates the run's status using optimistic concurrency
	// control. The update succeeds only if the current version matches
	// expectedVersion. On success, the version is incremented atomically.
	//
	// Returns ErrOptimisticLock if the version has changed (concurrent update).
	UpdateRunStatus(ctx context.Context, params UpdateRunStatusParams) error

	// -----------------------------------------------------------------------
	// Transform Stages
	// -----------------------------------------------------------------------

	// InsertStageResults batch-inserts stage execution results for a run.
	// Uses pgx Batch to group INSERTs into a single roundtrip.
	InsertStageResults(ctx context.Context, runID string, stages []StageResultRow) error

	// GetStagesByRun retrieves all stages for a run, ordered by ordinal.
	GetStagesByRun(ctx context.Context, runID string) ([]StageResultRow, error)

	// -----------------------------------------------------------------------
	// Column Lineage
	// -----------------------------------------------------------------------

	// InsertLineageBatch bulk-inserts lineage edges using PostgreSQL's COPY
	// protocol for maximum throughput (100K+ rows).
	InsertLineageBatch(ctx context.Context, runID string, edges []LineageEdgeRow) error

	// TraceLineageBackward performs a recursive CTE traversal starting from
	// a target column, walking backward to find all source columns in the
	// derivation chain.
	TraceLineageBackward(ctx context.Context, runID, targetStage, targetColumn string) ([]LineageEdgeRow, error)

	// TraceLineageForward performs a recursive CTE traversal starting from
	// a source column, walking forward to find all affected output columns.
	TraceLineageForward(ctx context.Context, runID, sourceStage, sourceColumn string) ([]LineageEdgeRow, error)

	// GetRunLineage retrieves the complete lineage graph for a pipeline run.
	GetRunLineage(ctx context.Context, runID string) ([]LineageEdgeRow, error)

	// -----------------------------------------------------------------------
	// Lifecycle
	// -----------------------------------------------------------------------

	// Close releases any database connections held by the repository.
	Close()
}

// UpdateRunStatusParams groups the parameters for an OCC-protected status update.
type UpdateRunStatusParams struct {
	RunID           string
	NewStatus       string
	ExpectedVersion int
	ErrorMessage    *string
	TotalRecords    int64
	TotalDuration   string // interval string, e.g. "172ms"
}
