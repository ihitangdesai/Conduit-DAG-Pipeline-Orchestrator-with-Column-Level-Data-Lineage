package store

import (
	"fmt"
	"time"

	"github.com/conduit-engine/conduit/pkg/conduit"
)

// Bridge converts Phase 1 engine types into database row structs for
// persistence. This keeps the engine package free of database concerns.

// RunFromResult creates a PipelineRunRow from execution metadata.
func RunFromResult(name string, result *conduit.PipelineResult, runErr error) PipelineRunRow {
	status := "completed"
	var errMsg *string
	if runErr != nil {
		status = "failed"
		s := runErr.Error()
		errMsg = &s
	}

	var totalRecords int64
	for _, sr := range result.StageResults {
		totalRecords += sr.RecordsProcessed
	}

	return PipelineRunRow{
		Name:          name,
		Status:        status,
		Version:       1,
		TotalRecords:  totalRecords,
		TotalDuration: result.Duration,
		ErrorMessage:  errMsg,
		CreatedAt:     time.Now(),
		UpdatedAt:     time.Now(),
	}
}

// StagesFromResult converts all stage results into StageResultRow slices,
// maintaining topological ordering via the ordinal field.
func StagesFromResult(result *conduit.PipelineResult, topoOrder []string) []StageResultRow {
	rows := make([]StageResultRow, 0, len(result.StageResults))

	for i, stageID := range topoOrder {
		sr, ok := result.StageResults[stageID]
		if !ok {
			continue
		}

		var errMsg *string
		if sr.Err != nil {
			s := sr.Err.Error()
			errMsg = &s
		}

		rows = append(rows, StageResultRow{
			StageID:          sr.StageID,
			StageName:        sr.StageID, // Name can be enriched from DAG
			RecordsProcessed: sr.RecordsProcessed,
			DurationMicros:   sr.Duration.Microseconds(),
			Ordinal:          i,
			ErrorMessage:     errMsg,
		})
	}

	return rows
}

// LineageEdgesFromGraph converts the engine's LineageGraph into a flat
// slice of LineageEdgeRow structs ready for batch insertion.
func LineageEdgesFromGraph(lineage *conduit.LineageGraph) []LineageEdgeRow {
	graph := lineage.GetFullGraph()
	edges := make([]LineageEdgeRow, 0, len(graph))

	for output, inputs := range graph {
		for _, input := range inputs {
			edges = append(edges, LineageEdgeRow{
				SourceStage:  input.StageID,
				SourceColumn: input.ColumnName,
				TargetStage:  output.StageID,
				TargetColumn: output.ColumnName,
			})
		}
	}

	return edges
}

// PersistResult is a convenience function that persists a complete pipeline
// result (run + stages + lineage) to the repository in a single call.
//
// It creates the run, inserts stage results, inserts lineage edges via COPY,
// and updates the run status with OCC — all in sequence.
func PersistResult(
	ctx interface{ Done() <-chan struct{} }, // minimal context
	repo Repository,
	name string,
	result *conduit.PipelineResult,
	topoOrder []string,
	runErr error,
) (PipelineRunRow, error) {
	// Use the full context.Context type internally.
	ctxFull, ok := ctx.(interface {
		Done() <-chan struct{}
		Err() error
		Deadline() (time.Time, bool)
		Value(any) any
	})
	if !ok {
		return PipelineRunRow{}, fmt.Errorf("bridge: invalid context type")
	}

	// 1. Create the run.
	run, err := repo.CreateRun(ctxFull, name)
	if err != nil {
		return PipelineRunRow{}, fmt.Errorf("persist: create run: %w", err)
	}

	// 2. Insert stage results.
	stages := StagesFromResult(result, topoOrder)
	if err := repo.InsertStageResults(ctxFull, run.ID, stages); err != nil {
		return run, fmt.Errorf("persist: insert stages: %w", err)
	}

	// 3. Insert lineage edges via COPY.
	edges := LineageEdgesFromGraph(result.Lineage)
	if err := repo.InsertLineageBatch(ctxFull, run.ID, edges); err != nil {
		return run, fmt.Errorf("persist: insert lineage: %w", err)
	}

	// 4. Update run status with OCC.
	status := "completed"
	var errMsg *string
	if runErr != nil {
		status = "failed"
		s := runErr.Error()
		errMsg = &s
	}

	var totalRecords int64
	for _, sr := range result.StageResults {
		totalRecords += sr.RecordsProcessed
	}

	if err := repo.UpdateRunStatus(ctxFull, UpdateRunStatusParams{
		RunID:           run.ID,
		NewStatus:       status,
		ExpectedVersion: run.Version,
		ErrorMessage:    errMsg,
		TotalRecords:    totalRecords,
		TotalDuration:   fmt.Sprintf("%d microseconds", result.Duration.Microseconds()),
	}); err != nil {
		return run, fmt.Errorf("persist: update status: %w", err)
	}

	return run, nil
}
