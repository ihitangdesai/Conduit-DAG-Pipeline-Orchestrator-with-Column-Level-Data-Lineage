// Conduit Demo — 3-stage pipeline with 100K records and lineage tracking.
//
// Usage:
//
//	go run ./cmd/demo/
package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/conduit-engine/conduit/pkg/conduit"
)

func main() {
	const recordCount = 100_000

	fmt.Println("╔══════════════════════════════════════════════════════╗")
	fmt.Println("║              CONDUIT — Pipeline Demo                ║")
	fmt.Printf("║  Records: %-42d ║\n", recordCount)
	fmt.Println("╚══════════════════════════════════════════════════════╝")
	fmt.Println()

	// -----------------------------------------------------------------------
	// 1. Define the DAG: Source → Transform → Sink
	// -----------------------------------------------------------------------

	dag := conduit.NewDAG()

	// Stage 1: Source — passthrough, emits {id, name}.
	if err := dag.AddStage(conduit.Stage{
		ID:   "source",
		Name: "Source (Passthrough)",
		Transform: func(ctx context.Context, in <-chan conduit.Record, out chan<- conduit.Record, _ conduit.LineageTracker) error {
			for rec := range in {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case out <- rec:
				}
			}
			return nil
		},
	}); err != nil {
		fmt.Fprintf(os.Stderr, "add source: %v\n", err)
		os.Exit(1)
	}

	// Stage 2: Transform — derives upper_name from name.
	if err := dag.AddStage(conduit.Stage{
		ID:        "transform",
		Name:      "Transform (Uppercase)",
		DependsOn: []string{"source"},
		Transform: func(ctx context.Context, in <-chan conduit.Record, out chan<- conduit.Record, tracker conduit.LineageTracker) error {
			lineageRecorded := false
			for rec := range in {
				newRec := conduit.Record{
					"id":         rec["id"],
					"name":       rec["name"],
					"upper_name": strings.ToUpper(rec["name"].(string)),
				}
				if !lineageRecorded {
					tracker.RecordDerivation(
						conduit.Column{StageID: "transform", ColumnName: "upper_name"},
						conduit.Column{StageID: "source", ColumnName: "name"},
					)
					lineageRecorded = true
				}
				select {
				case <-ctx.Done():
					return ctx.Err()
				case out <- newRec:
				}
			}
			return nil
		},
	}); err != nil {
		fmt.Fprintf(os.Stderr, "add transform: %v\n", err)
		os.Exit(1)
	}

	// Stage 3: Sink — derives name_length from upper_name.
	if err := dag.AddStage(conduit.Stage{
		ID:        "sink",
		Name:      "Sink (Name Length)",
		DependsOn: []string{"transform"},
		Transform: func(ctx context.Context, in <-chan conduit.Record, out chan<- conduit.Record, tracker conduit.LineageTracker) error {
			lineageRecorded := false
			for rec := range in {
				upperName := rec["upper_name"].(string)
				newRec := conduit.Record{
					"id":          rec["id"],
					"upper_name":  upperName,
					"name_length": len(upperName),
				}
				if !lineageRecorded {
					tracker.RecordDerivation(
						conduit.Column{StageID: "sink", ColumnName: "name_length"},
						conduit.Column{StageID: "transform", ColumnName: "upper_name"},
					)
					lineageRecorded = true
				}
				select {
				case <-ctx.Done():
					return ctx.Err()
				case out <- newRec:
				}
			}
			return nil
		},
	}); err != nil {
		fmt.Fprintf(os.Stderr, "add sink: %v\n", err)
		os.Exit(1)
	}

	// -----------------------------------------------------------------------
	// 2. Generate input data.
	// -----------------------------------------------------------------------

	fmt.Printf("⏳ Generating %d records...\n", recordCount)
	input := make([]conduit.Record, recordCount)
	for i := 0; i < recordCount; i++ {
		input[i] = conduit.Record{
			"id":   i,
			"name": fmt.Sprintf("user_%d", i),
		}
	}

	// -----------------------------------------------------------------------
	// 3. Run the pipeline.
	// -----------------------------------------------------------------------

	fmt.Println("🚀 Starting pipeline execution...")
	fmt.Println()

	engine := conduit.NewEngine(dag, conduit.EngineConfig{
		ChannelBufferSize: 2048,
		MaxParallelStages: 0, // unlimited
	})

	start := time.Now()
	result, err := engine.Run(context.Background(), input)
	elapsed := time.Since(start)

	if err != nil {
		fmt.Fprintf(os.Stderr, "❌ Pipeline failed: %v\n", err)
		os.Exit(1)
	}

	// -----------------------------------------------------------------------
	// 4. Print results.
	// -----------------------------------------------------------------------

	fmt.Println("╔══════════════════════════════════════════════════════╗")
	fmt.Println("║               EXECUTION RESULTS                     ║")
	fmt.Println("╠══════════════════════════════════════════════════════╣")
	fmt.Printf("║  Total Pipeline Duration:  %-26v║\n", elapsed.Round(time.Millisecond))
	fmt.Println("╠══════════════════════════════════════════════════════╣")

	for _, stageID := range []string{"source", "transform", "sink"} {
		sr := result.StageResults[stageID]
		stage, _ := dag.GetStage(stageID)
		fmt.Printf("║  %-20s │ %6d records │ %10v ║\n",
			stage.Name,
			sr.RecordsProcessed,
			sr.Duration.Round(time.Microsecond),
		)
	}
	fmt.Println("╚══════════════════════════════════════════════════════╝")
	fmt.Println()

	// -----------------------------------------------------------------------
	// 5. Print lineage.
	// -----------------------------------------------------------------------

	fmt.Print(result.Lineage.PrintLineage())
	fmt.Println()

	// Trace name_length back to its origin.
	sinkCol := conduit.Column{StageID: "sink", ColumnName: "name_length"}
	origins := result.Lineage.TraceOrigins(sinkCol)
	fmt.Printf("🔍 Full lineage trace for %s:\n", sinkCol)
	fmt.Printf("   sink.name_length ← transform.upper_name ← ")
	for i, o := range origins {
		if i > 0 {
			fmt.Print(", ")
		}
		fmt.Print(o)
	}
	fmt.Println()

	// Performance check.
	fmt.Println()
	if elapsed < 2*time.Second {
		fmt.Printf("✅ Performance target met: %d records in %v (< 2s)\n", recordCount, elapsed.Round(time.Millisecond))
	} else {
		fmt.Printf("⚠️  Performance target missed: %d records in %v (>= 2s)\n", recordCount, elapsed.Round(time.Millisecond))
	}
}
