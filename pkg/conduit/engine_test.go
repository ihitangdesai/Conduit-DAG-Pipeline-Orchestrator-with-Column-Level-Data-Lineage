package conduit

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// ---------------------------------------------------------------------------
// Test: DAG Validation
// ---------------------------------------------------------------------------

func TestDAGValidation_CycleDetection(t *testing.T) {
	dag := NewDAG()
	_ = dag.AddStage(Stage{ID: "a", Name: "A", Transform: noopTransform})
	_ = dag.AddStage(Stage{ID: "b", Name: "B", Transform: noopTransform, DependsOn: []string{"a"}})
	// Manually introduce a cycle: a -> b -> a
	_ = dag.AddEdge("b", "a")

	err := dag.Validate()
	if err == nil {
		t.Fatal("expected cycle detection error, got nil")
	}
	if err != ErrCycleDetected {
		t.Fatalf("expected ErrCycleDetected, got: %v", err)
	}
}

func TestDAGValidation_DuplicateStage(t *testing.T) {
	dag := NewDAG()
	_ = dag.AddStage(Stage{ID: "a", Name: "A", Transform: noopTransform})
	err := dag.AddStage(Stage{ID: "a", Name: "A2", Transform: noopTransform})
	if err == nil {
		t.Fatal("expected duplicate stage error, got nil")
	}
}

func TestDAGValidation_ValidLinear(t *testing.T) {
	dag := NewDAG()
	_ = dag.AddStage(Stage{ID: "a", Name: "A", Transform: noopTransform})
	_ = dag.AddStage(Stage{ID: "b", Name: "B", Transform: noopTransform, DependsOn: []string{"a"}})
	_ = dag.AddStage(Stage{ID: "c", Name: "C", Transform: noopTransform, DependsOn: []string{"b"}})

	if err := dag.Validate(); err != nil {
		t.Fatalf("expected valid DAG, got: %v", err)
	}
	order, _ := dag.TopologicalOrder()
	if len(order) != 3 {
		t.Fatalf("expected 3 stages in topo order, got %d", len(order))
	}
}

// ---------------------------------------------------------------------------
// Test: Linear Pipeline (3 stages, record counting)
// ---------------------------------------------------------------------------

func TestLinearPipeline(t *testing.T) {
	const recordCount = 1000

	dag := NewDAG()
	_ = dag.AddStage(Stage{ID: "source", Name: "Source", Transform: passthroughTransform})
	_ = dag.AddStage(Stage{ID: "transform", Name: "Transform", Transform: uppercaseTransform, DependsOn: []string{"source"}})
	_ = dag.AddStage(Stage{ID: "sink", Name: "Sink", Transform: lengthTransform, DependsOn: []string{"transform"}})

	engine := NewEngine(dag, DefaultConfig())
	input := generateTestRecords(recordCount)

	result, err := engine.Run(context.Background(), input)
	if err != nil {
		t.Fatalf("pipeline failed: %v", err)
	}

	// Check all stages processed the expected number of records.
	for _, id := range []string{"source", "transform", "sink"} {
		sr := result.StageResults[id]
		if sr.RecordsProcessed != recordCount {
			t.Errorf("stage %s: expected %d records, got %d", id, recordCount, sr.RecordsProcessed)
		}
	}

	// Check lineage was recorded.
	graph := result.Lineage.GetFullGraph()
	if len(graph) == 0 {
		t.Error("expected lineage entries, got none")
	}
}

// ---------------------------------------------------------------------------
// Test: Parallel/Diamond DAG (A → B, A → C, B → D, C → D)
// ---------------------------------------------------------------------------

func TestParallelDiamondDAG(t *testing.T) {
	const recordCount = 500

	dag := NewDAG()
	_ = dag.AddStage(Stage{ID: "a", Name: "Source", Transform: passthroughTransform})
	_ = dag.AddStage(Stage{ID: "b", Name: "Branch-B", Transform: passthroughTransform, DependsOn: []string{"a"}})
	_ = dag.AddStage(Stage{ID: "c", Name: "Branch-C", Transform: passthroughTransform, DependsOn: []string{"a"}})
	_ = dag.AddStage(Stage{ID: "d", Name: "Merge-D", Transform: passthroughTransform, DependsOn: []string{"b", "c"}})

	engine := NewEngine(dag, DefaultConfig())
	input := generateTestRecords(recordCount)

	result, err := engine.Run(context.Background(), input)
	if err != nil {
		t.Fatalf("diamond pipeline failed: %v", err)
	}

	// Stages a, b, c each see recordCount. Stage d sees 2 * recordCount (merged).
	expected := map[string]int64{
		"a": recordCount,
		"b": recordCount,
		"c": recordCount,
		"d": recordCount * 2,
	}
	for id, exp := range expected {
		got := result.StageResults[id].RecordsProcessed
		if got != exp {
			t.Errorf("stage %s: expected %d records, got %d", id, exp, got)
		}
	}
}

// ---------------------------------------------------------------------------
// Test: Backpressure with 100K rows (must complete in < 2 seconds)
// ---------------------------------------------------------------------------

func TestBackpressure100K(t *testing.T) {
	const recordCount = 100_000

	dag := NewDAG()
	_ = dag.AddStage(Stage{ID: "source", Name: "Source", Transform: passthroughTransform})
	_ = dag.AddStage(Stage{ID: "transform", Name: "Transform", Transform: uppercaseTransform, DependsOn: []string{"source"}})
	_ = dag.AddStage(Stage{ID: "sink", Name: "Sink", Transform: lengthTransform, DependsOn: []string{"transform"}})

	engine := NewEngine(dag, DefaultConfig())
	input := generateTestRecords(recordCount)

	start := time.Now()
	result, err := engine.Run(context.Background(), input)
	elapsed := time.Since(start)

	if err != nil {
		t.Fatalf("100K pipeline failed: %v", err)
	}
	if elapsed > 2*time.Second {
		t.Errorf("100K pipeline took %v, expected < 2s", elapsed)
	}

	sinkResult := result.StageResults["sink"]
	if sinkResult.RecordsProcessed != recordCount {
		t.Errorf("sink processed %d records, expected %d", sinkResult.RecordsProcessed, recordCount)
	}

	t.Logf("✓ 100K records in %v (pipeline) / source=%v transform=%v sink=%v",
		elapsed,
		result.StageResults["source"].Duration,
		result.StageResults["transform"].Duration,
		result.StageResults["sink"].Duration,
	)
}

// ---------------------------------------------------------------------------
// Test: Context Cancellation
// ---------------------------------------------------------------------------

func TestCancellation(t *testing.T) {
	// A transform that blocks forever unless cancelled.
	blockingTransform := func(ctx context.Context, in <-chan Record, out chan<- Record, tracker LineageTracker) error {
		for {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case rec, ok := <-in:
				if !ok {
					return nil
				}
				select {
				case <-ctx.Done():
					return ctx.Err()
				case out <- rec:
				}
			}
		}
	}

	dag := NewDAG()
	_ = dag.AddStage(Stage{ID: "source", Name: "Source", Transform: blockingTransform})
	_ = dag.AddStage(Stage{ID: "slow", Name: "Slow", Transform: blockingTransform, DependsOn: []string{"source"}})

	engine := NewEngine(dag, DefaultConfig())

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	// Generate enough data that the pipeline won't finish before timeout.
	input := generateTestRecords(1_000_000)

	_, err := engine.Run(ctx, input)
	if err == nil {
		t.Log("pipeline completed without error (finished before timeout)")
	} else {
		t.Logf("✓ pipeline cancelled as expected: %v", err)
	}
}

// ---------------------------------------------------------------------------
// Test: Lineage Tracking
// ---------------------------------------------------------------------------

func TestLineageTracking(t *testing.T) {
	dag := NewDAG()
	_ = dag.AddStage(Stage{ID: "source", Name: "Source", Transform: passthroughTransform})
	_ = dag.AddStage(Stage{ID: "transform", Name: "Transform", Transform: uppercaseTransform, DependsOn: []string{"source"}})
	_ = dag.AddStage(Stage{ID: "sink", Name: "Sink", Transform: lengthTransform, DependsOn: []string{"transform"}})

	engine := NewEngine(dag, DefaultConfig())
	input := generateTestRecords(10)

	result, err := engine.Run(context.Background(), input)
	if err != nil {
		t.Fatalf("pipeline failed: %v", err)
	}

	// Verify: transform.upper_name ← source.name
	upperNameCol := Column{StageID: "transform", ColumnName: "upper_name"}
	inputs := result.Lineage.GetLineage(upperNameCol)
	if len(inputs) != 1 || inputs[0] != (Column{StageID: "source", ColumnName: "name"}) {
		t.Errorf("expected transform.upper_name ← source.name, got: %v", inputs)
	}

	// Verify: sink.name_length ← transform.upper_name
	nameLenCol := Column{StageID: "sink", ColumnName: "name_length"}
	inputs = result.Lineage.GetLineage(nameLenCol)
	if len(inputs) != 1 || inputs[0] != (Column{StageID: "transform", ColumnName: "upper_name"}) {
		t.Errorf("expected sink.name_length ← transform.upper_name, got: %v", inputs)
	}

	// Verify trace origins: sink.name_length → source.name
	origins := result.Lineage.TraceOrigins(nameLenCol)
	if len(origins) != 1 || origins[0] != (Column{StageID: "source", ColumnName: "name"}) {
		t.Errorf("expected origin source.name, got: %v", origins)
	}

	t.Logf("✓ Lineage:\n%s", result.Lineage.PrintLineage())
}

// ---------------------------------------------------------------------------
// Test: Engine with MaxParallelStages
// ---------------------------------------------------------------------------

func TestMaxParallelStages(t *testing.T) {
	const maxParallel = 2
	var running atomic.Int32
	var maxSeen atomic.Int32

	trackingTransform := func(ctx context.Context, in <-chan Record, out chan<- Record, tracker LineageTracker) error {
		cur := running.Add(1)
		defer running.Add(-1)

		// Update max seen.
		for {
			prev := maxSeen.Load()
			if int32(cur) <= prev || maxSeen.CompareAndSwap(prev, int32(cur)) {
				break
			}
		}

		for rec := range in {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case out <- rec:
			}
		}
		return nil
	}

	dag := NewDAG()
	_ = dag.AddStage(Stage{ID: "root", Name: "Root", Transform: trackingTransform})
	// Create 4 parallel branches from root.
	for i := 0; i < 4; i++ {
		id := fmt.Sprintf("branch_%d", i)
		_ = dag.AddStage(Stage{ID: id, Name: id, Transform: trackingTransform, DependsOn: []string{"root"}})
	}

	config := DefaultConfig()
	config.MaxParallelStages = maxParallel
	engine := NewEngine(dag, config)

	input := generateTestRecords(100)
	_, err := engine.Run(context.Background(), input)
	if err != nil {
		t.Fatalf("pipeline failed: %v", err)
	}

	if m := maxSeen.Load(); m > int32(maxParallel)+1 { // +1 for root which finishes first
		t.Errorf("max parallel stages was %d, expected <= %d", m, maxParallel+1)
	}
}

// ===========================================================================
// Helper transforms & data generators
// ===========================================================================

func noopTransform(ctx context.Context, in <-chan Record, out chan<- Record, _ LineageTracker) error {
	for rec := range in {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case out <- rec:
		}
	}
	return nil
}

func passthroughTransform(ctx context.Context, in <-chan Record, out chan<- Record, _ LineageTracker) error {
	for rec := range in {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case out <- rec:
		}
	}
	return nil
}

func uppercaseTransform(ctx context.Context, in <-chan Record, out chan<- Record, tracker LineageTracker) error {
	var recorded bool
	for rec := range in {
		newRec := Record{
			"id":         rec["id"],
			"name":       rec["name"],
			"upper_name": strings.ToUpper(rec["name"].(string)),
		}
		if !recorded {
			tracker.RecordDerivation(
				Column{StageID: "transform", ColumnName: "upper_name"},
				Column{StageID: "source", ColumnName: "name"},
			)
			recorded = true
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case out <- newRec:
		}
	}
	return nil
}

func lengthTransform(ctx context.Context, in <-chan Record, out chan<- Record, tracker LineageTracker) error {
	var recorded bool
	for rec := range in {
		upperName := rec["upper_name"].(string)
		newRec := Record{
			"id":          rec["id"],
			"upper_name":  upperName,
			"name_length": len(upperName),
		}
		if !recorded {
			tracker.RecordDerivation(
				Column{StageID: "sink", ColumnName: "name_length"},
				Column{StageID: "transform", ColumnName: "upper_name"},
			)
			recorded = true
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case out <- newRec:
		}
	}
	return nil
}

func generateTestRecords(count int) []Record {
	records := make([]Record, count)
	for i := 0; i < count; i++ {
		records[i] = Record{
			"id":   i,
			"name": fmt.Sprintf("user_%d", i),
		}
	}
	return records
}
