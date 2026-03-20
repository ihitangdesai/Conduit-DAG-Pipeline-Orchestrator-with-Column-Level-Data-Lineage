// Package conduit provides a DAG-based pipeline orchestrator with
// concurrent stage execution and column-level data lineage tracking.
package conduit

import (
	"context"
	"time"
)

// Record represents a single row of data flowing through the pipeline.
// Keys are column names, values are arbitrary data.
type Record map[string]any

// Column uniquely identifies a column within the context of a specific stage.
type Column struct {
	StageID    string
	ColumnName string
}

// String returns a human-readable representation of the column reference.
func (c Column) String() string {
	return c.StageID + "." + c.ColumnName
}

// TransformFunc defines a user-supplied processing function for a pipeline stage.
//
// It reads records from the input channel, processes them, and writes results
// to the output channel. The LineageTracker should be used to declare column
// derivations. The function must respect context cancellation and return any
// processing errors.
//
// The function MUST NOT close the output channel — the engine handles that.
type TransformFunc func(ctx context.Context, in <-chan Record, out chan<- Record, tracker LineageTracker) error

// Stage represents a single node in the pipeline DAG.
type Stage struct {
	// ID is the unique identifier for this stage within the DAG.
	ID string

	// Name is a human-readable name for display and logging.
	Name string

	// Transform is the user-defined processing function.
	Transform TransformFunc

	// DependsOn lists the IDs of stages that must complete before this stage
	// can begin. Data flows from dependency stages into this one.
	DependsOn []string
}

// StageResult captures the outcome of executing a single stage.
type StageResult struct {
	StageID          string
	RecordsProcessed int64
	Duration         time.Duration
	Err              error
}

// PipelineResult captures the outcome of a complete pipeline run.
type PipelineResult struct {
	StageResults map[string]*StageResult
	Lineage      *LineageGraph
	Duration     time.Duration
}

// EngineConfig controls the execution behavior of the pipeline engine.
type EngineConfig struct {
	// ChannelBufferSize is the capacity of buffered channels between stages.
	// Larger values allow more in-flight records but consume more memory.
	// Default: 1024.
	ChannelBufferSize int

	// MaxParallelStages limits the number of stages that can execute
	// concurrently. 0 means unlimited (bounded only by the DAG structure).
	MaxParallelStages int
}

// DefaultConfig returns an EngineConfig with sensible production defaults.
func DefaultConfig() EngineConfig {
	return EngineConfig{
		ChannelBufferSize: 1024,
		MaxParallelStages: 0,
	}
}
