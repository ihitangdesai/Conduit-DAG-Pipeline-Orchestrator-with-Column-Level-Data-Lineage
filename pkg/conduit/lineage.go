package conduit

import (
	"fmt"
	"sort"
	"strings"
	"sync"
)

// LineageTracker is the interface injected into TransformFuncs to record
// column-level derivations during execution.
type LineageTracker interface {
	// RecordDerivation declares that the output column was derived from
	// one or more input columns. This is called from within a TransformFunc
	// and must be safe for concurrent use.
	RecordDerivation(output Column, inputs ...Column)
}

// LineageGraph is a thread-safe, directed graph that captures column-level
// data lineage across pipeline stages.
type LineageGraph struct {
	mu    sync.RWMutex
	edges map[Column][]Column // output column -> input columns it was derived from
}

// NewLineageGraph creates an empty lineage graph.
func NewLineageGraph() *LineageGraph {
	return &LineageGraph{
		edges: make(map[Column][]Column),
	}
}

// RecordDerivation records that an output column was derived from the given
// input columns. Thread-safe via mutex.
func (lg *LineageGraph) RecordDerivation(output Column, inputs ...Column) {
	lg.mu.Lock()
	defer lg.mu.Unlock()

	// Deduplicate: only add inputs not already recorded for this output.
	existing := lg.edges[output]
	seen := make(map[Column]bool, len(existing))
	for _, c := range existing {
		seen[c] = true
	}
	for _, in := range inputs {
		if !seen[in] {
			lg.edges[output] = append(lg.edges[output], in)
			seen[in] = true
		}
	}
}

// GetLineage returns the direct input columns that a given output column was
// derived from.
func (lg *LineageGraph) GetLineage(col Column) []Column {
	lg.mu.RLock()
	defer lg.mu.RUnlock()

	result := make([]Column, len(lg.edges[col]))
	copy(result, lg.edges[col])
	return result
}

// TraceOrigins recursively traces a column back to its ultimate source columns
// (columns with no further upstream derivations).
func (lg *LineageGraph) TraceOrigins(col Column) []Column {
	lg.mu.RLock()
	defer lg.mu.RUnlock()

	visited := make(map[Column]bool)
	var origins []Column

	var walk func(c Column)
	walk = func(c Column) {
		if visited[c] {
			return
		}
		visited[c] = true

		parents, hasParents := lg.edges[c]
		if !hasParents || len(parents) == 0 {
			origins = append(origins, c)
			return
		}
		for _, p := range parents {
			walk(p)
		}
	}
	walk(col)

	return origins
}

// GetFullGraph returns a snapshot of the complete lineage graph.
func (lg *LineageGraph) GetFullGraph() map[Column][]Column {
	lg.mu.RLock()
	defer lg.mu.RUnlock()

	snapshot := make(map[Column][]Column, len(lg.edges))
	for k, v := range lg.edges {
		cp := make([]Column, len(v))
		copy(cp, v)
		snapshot[k] = cp
	}
	return snapshot
}

// PrintLineage prints the full lineage graph in a human-readable format,
// sorted for deterministic output.
func (lg *LineageGraph) PrintLineage() string {
	graph := lg.GetFullGraph()

	// Collect and sort output columns for deterministic printing.
	outputs := make([]Column, 0, len(graph))
	for out := range graph {
		outputs = append(outputs, out)
	}
	sort.Slice(outputs, func(i, j int) bool {
		if outputs[i].StageID != outputs[j].StageID {
			return outputs[i].StageID < outputs[j].StageID
		}
		return outputs[i].ColumnName < outputs[j].ColumnName
	})

	var sb strings.Builder
	sb.WriteString("╔══════════════════════════════════════════════════════╗\n")
	sb.WriteString("║           COLUMN-LEVEL DATA LINEAGE                 ║\n")
	sb.WriteString("╠══════════════════════════════════════════════════════╣\n")

	for _, out := range outputs {
		inputs := graph[out]
		inputStrs := make([]string, len(inputs))
		for i, in := range inputs {
			inputStrs[i] = in.String()
		}
		sort.Strings(inputStrs)
		sb.WriteString(fmt.Sprintf("║  %-20s ← %s\n", out.String(), strings.Join(inputStrs, ", ")))
	}

	sb.WriteString("╚══════════════════════════════════════════════════════╝\n")
	return sb.String()
}
