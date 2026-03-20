// Package store provides the persistence layer for Conduit pipeline runs,
// transform stage results, and column-level lineage data.
package store

import (
	"time"
)

// PipelineRunRow represents a row in the pipeline_runs table.
type PipelineRunRow struct {
	ID            string        `json:"id"`
	Name          string        `json:"name"`
	Status        string        `json:"status"`
	Version       int           `json:"version"`
	TotalRecords  int64         `json:"total_records"`
	TotalDuration time.Duration `json:"total_duration"`
	ErrorMessage  *string       `json:"error_message,omitempty"`
	CreatedAt     time.Time     `json:"created_at"`
	UpdatedAt     time.Time     `json:"updated_at"`
}

// StageResultRow represents a row in the transform_stages table.
type StageResultRow struct {
	ID               string  `json:"id"`
	RunID            string  `json:"run_id"`
	StageID          string  `json:"stage_id"`
	StageName        string  `json:"stage_name"`
	RecordsProcessed int64   `json:"records_processed"`
	DurationMicros   int64   `json:"duration_ms"` // microseconds
	Ordinal          int     `json:"ordinal"`
	ErrorMessage     *string `json:"error_message,omitempty"`
}

// LineageEdgeRow represents a row in the column_lineage table.
// Each row is one directed edge: source_column → target_column.
type LineageEdgeRow struct {
	ID           string `json:"id"`
	RunID        string `json:"run_id"`
	SourceStage  string `json:"source_stage"`
	SourceColumn string `json:"source_column"`
	TargetStage  string `json:"target_stage"`
	TargetColumn string `json:"target_column"`
	Depth        int    `json:"depth,omitempty"` // populated by CTE traversal
}

// LineageChain is the result of a recursive CTE lineage traversal.
type LineageChain struct {
	// TargetStage and TargetColumn identify the starting point of the trace.
	TargetStage  string
	TargetColumn string
	// Edges are ordered by depth (nearest parent first, ultimate source last).
	Edges []LineageEdgeRow
}
