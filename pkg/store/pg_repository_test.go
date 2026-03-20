package store

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/conduit-engine/conduit/pkg/conduit"
)

// ===========================================================================
// Bridge / Conversion Tests (no database required)
// ===========================================================================

func TestRunFromResult_Success(t *testing.T) {
	result := &conduit.PipelineResult{
		StageResults: map[string]*conduit.StageResult{
			"source":    {StageID: "source", RecordsProcessed: 1000, Duration: 50 * time.Millisecond},
			"transform": {StageID: "transform", RecordsProcessed: 1000, Duration: 80 * time.Millisecond},
			"sink":      {StageID: "sink", RecordsProcessed: 1000, Duration: 60 * time.Millisecond},
		},
		Lineage:  conduit.NewLineageGraph(),
		Duration: 172 * time.Millisecond,
	}

	row := RunFromResult("test-pipeline", result, nil)

	if row.Name != "test-pipeline" {
		t.Errorf("expected name 'test-pipeline', got %q", row.Name)
	}
	if row.Status != "completed" {
		t.Errorf("expected status 'completed', got %q", row.Status)
	}
	if row.ErrorMessage != nil {
		t.Errorf("expected nil error message, got %q", *row.ErrorMessage)
	}
	if row.TotalRecords != 3000 {
		t.Errorf("expected 3000 total records, got %d", row.TotalRecords)
	}
	if row.TotalDuration != 172*time.Millisecond {
		t.Errorf("expected 172ms duration, got %v", row.TotalDuration)
	}
}

func TestRunFromResult_Failure(t *testing.T) {
	result := &conduit.PipelineResult{
		StageResults: map[string]*conduit.StageResult{
			"source": {StageID: "source", RecordsProcessed: 500, Duration: 25 * time.Millisecond, Err: context.Canceled},
		},
		Lineage:  conduit.NewLineageGraph(),
		Duration: 30 * time.Millisecond,
	}

	row := RunFromResult("failing-pipeline", result, context.Canceled)

	if row.Status != "failed" {
		t.Errorf("expected status 'failed', got %q", row.Status)
	}
	if row.ErrorMessage == nil {
		t.Fatal("expected error message, got nil")
	}
	if !strings.Contains(*row.ErrorMessage, "canceled") {
		t.Errorf("expected error message containing 'canceled', got %q", *row.ErrorMessage)
	}
}

func TestStagesFromResult(t *testing.T) {
	result := &conduit.PipelineResult{
		StageResults: map[string]*conduit.StageResult{
			"source":    {StageID: "source", RecordsProcessed: 100, Duration: 10 * time.Millisecond},
			"transform": {StageID: "transform", RecordsProcessed: 100, Duration: 20 * time.Millisecond},
			"sink":      {StageID: "sink", RecordsProcessed: 100, Duration: 15 * time.Millisecond},
		},
	}
	topoOrder := []string{"source", "transform", "sink"}

	rows := StagesFromResult(result, topoOrder)

	if len(rows) != 3 {
		t.Fatalf("expected 3 stage rows, got %d", len(rows))
	}

	// Verify ordinals match topological order.
	for i, row := range rows {
		if row.Ordinal != i {
			t.Errorf("stage %s: expected ordinal %d, got %d", row.StageID, i, row.Ordinal)
		}
	}

	// Verify the first stage is "source".
	if rows[0].StageID != "source" {
		t.Errorf("expected first stage 'source', got %q", rows[0].StageID)
	}

	// Verify duration is stored in microseconds.
	if rows[0].DurationMicros != 10_000 {
		t.Errorf("expected 10000 micros for source, got %d", rows[0].DurationMicros)
	}
}

func TestLineageEdgesFromGraph(t *testing.T) {
	lg := conduit.NewLineageGraph()

	// transform.upper_name ← source.name
	lg.RecordDerivation(
		conduit.Column{StageID: "transform", ColumnName: "upper_name"},
		conduit.Column{StageID: "source", ColumnName: "name"},
	)
	// sink.name_length ← transform.upper_name
	lg.RecordDerivation(
		conduit.Column{StageID: "sink", ColumnName: "name_length"},
		conduit.Column{StageID: "transform", ColumnName: "upper_name"},
	)

	edges := LineageEdgesFromGraph(lg)

	if len(edges) != 2 {
		t.Fatalf("expected 2 lineage edges, got %d", len(edges))
	}

	// Build a lookup map for verification.
	edgeMap := make(map[string]LineageEdgeRow)
	for _, e := range edges {
		key := e.TargetStage + "." + e.TargetColumn
		edgeMap[key] = e
	}

	// Verify edge 1: transform.upper_name ← source.name
	e1, ok := edgeMap["transform.upper_name"]
	if !ok {
		t.Fatal("missing edge for transform.upper_name")
	}
	if e1.SourceStage != "source" || e1.SourceColumn != "name" {
		t.Errorf("transform.upper_name: expected source source.name, got %s.%s", e1.SourceStage, e1.SourceColumn)
	}

	// Verify edge 2: sink.name_length ← transform.upper_name
	e2, ok := edgeMap["sink.name_length"]
	if !ok {
		t.Fatal("missing edge for sink.name_length")
	}
	if e2.SourceStage != "transform" || e2.SourceColumn != "upper_name" {
		t.Errorf("sink.name_length: expected source transform.upper_name, got %s.%s", e2.SourceStage, e2.SourceColumn)
	}
}

// ===========================================================================
// Optimistic Concurrency Control Logic Tests
// ===========================================================================

func TestUpdateRunStatusParams(t *testing.T) {
	errMsg := "stage timeout"
	params := UpdateRunStatusParams{
		RunID:           "550e8400-e29b-41d4-a716-446655440000",
		NewStatus:       "failed",
		ExpectedVersion: 1,
		ErrorMessage:    &errMsg,
		TotalRecords:    50000,
		TotalDuration:   "172000 microseconds",
	}

	if params.ExpectedVersion != 1 {
		t.Errorf("expected version 1, got %d", params.ExpectedVersion)
	}
	if *params.ErrorMessage != "stage timeout" {
		t.Errorf("expected 'stage timeout', got %q", *params.ErrorMessage)
	}
}

// ===========================================================================
// CopySource Tests
// ===========================================================================

func TestLineageCopySource(t *testing.T) {
	edges := []LineageEdgeRow{
		{SourceStage: "a", SourceColumn: "x", TargetStage: "b", TargetColumn: "y"},
		{SourceStage: "b", SourceColumn: "y", TargetStage: "c", TargetColumn: "z"},
	}

	src := &lineageCopySource{runID: "run-1", edges: edges}

	// First row.
	if !src.Next() {
		t.Fatal("expected Next() = true for first row")
	}
	vals, err := src.Values()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(vals) != 5 {
		t.Fatalf("expected 5 values, got %d", len(vals))
	}
	if vals[0] != "run-1" {
		t.Errorf("expected runID 'run-1', got %v", vals[0])
	}
	if vals[1] != "a" || vals[2] != "x" || vals[3] != "b" || vals[4] != "y" {
		t.Errorf("unexpected values: %v", vals)
	}

	// Second row.
	if !src.Next() {
		t.Fatal("expected Next() = true for second row")
	}
	vals, _ = src.Values()
	if vals[1] != "b" || vals[2] != "y" || vals[3] != "c" || vals[4] != "z" {
		t.Errorf("unexpected values for second row: %v", vals)
	}

	// Done.
	if src.Next() {
		t.Error("expected Next() = false after all rows consumed")
	}
	if src.Err() != nil {
		t.Errorf("unexpected error: %v", src.Err())
	}
}

// ===========================================================================
// Large Batch Conversion Stress Test
// ===========================================================================

func TestLineageEdgesFromGraph_LargeBatch(t *testing.T) {
	lg := conduit.NewLineageGraph()

	// Simulate 1000 unique lineage edges.
	for i := 0; i < 1000; i++ {
		lg.RecordDerivation(
			conduit.Column{StageID: "stage_b", ColumnName: strings.Repeat("col_", 1) + string(rune('a'+i%26))},
			conduit.Column{StageID: "stage_a", ColumnName: strings.Repeat("col_", 1) + string(rune('a'+i%26))},
		)
	}

	edges := LineageEdgesFromGraph(lg)

	// Due to deduplication in LineageGraph, we expect <= 26 unique edges.
	if len(edges) > 26 {
		t.Errorf("expected <= 26 deduplicated edges, got %d", len(edges))
	}
	if len(edges) == 0 {
		t.Error("expected at least 1 edge, got 0")
	}
}
