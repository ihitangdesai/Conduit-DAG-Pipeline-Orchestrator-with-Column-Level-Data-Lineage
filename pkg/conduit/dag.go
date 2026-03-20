package conduit

import (
	"errors"
	"fmt"
)

// DAG errors.
var (
	ErrStageNotFound    = errors.New("conduit: stage not found")
	ErrDuplicateStage   = errors.New("conduit: duplicate stage ID")
	ErrCycleDetected    = errors.New("conduit: cycle detected in DAG")
	ErrMissingDependency = errors.New("conduit: stage references a missing dependency")
)

// DAG represents a directed acyclic graph of pipeline stages.
// It is NOT safe for concurrent modification after construction;
// build the DAG fully before passing it to the Engine.
type DAG struct {
	stages   map[string]*Stage
	children map[string][]string // stageID -> downstream stage IDs
	parents  map[string][]string // stageID -> upstream stage IDs
	order    []string            // insertion order for deterministic iteration
}

// NewDAG creates an empty DAG.
func NewDAG() *DAG {
	return &DAG{
		stages:   make(map[string]*Stage),
		children: make(map[string][]string),
		parents:  make(map[string][]string),
	}
}

// AddStage registers a stage in the DAG.
// It also creates edges from each declared dependency to this stage.
func (d *DAG) AddStage(s Stage) error {
	if _, exists := d.stages[s.ID]; exists {
		return fmt.Errorf("%w: %s", ErrDuplicateStage, s.ID)
	}
	d.stages[s.ID] = &s
	d.order = append(d.order, s.ID)

	// Wire up dependency edges.
	for _, depID := range s.DependsOn {
		d.children[depID] = append(d.children[depID], s.ID)
		d.parents[s.ID] = append(d.parents[s.ID], depID)
	}

	return nil
}

// AddEdge adds a directed edge from → to, meaning data flows from → to.
func (d *DAG) AddEdge(from, to string) error {
	if _, ok := d.stages[from]; !ok {
		return fmt.Errorf("%w: %s", ErrStageNotFound, from)
	}
	if _, ok := d.stages[to]; !ok {
		return fmt.Errorf("%w: %s", ErrStageNotFound, to)
	}
	d.children[from] = append(d.children[from], to)
	d.parents[to] = append(d.parents[to], from)
	return nil
}

// GetStage returns the stage with the given ID, or an error if not found.
func (d *DAG) GetStage(id string) (*Stage, error) {
	s, ok := d.stages[id]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrStageNotFound, id)
	}
	return s, nil
}

// Roots returns stage IDs with no upstream dependencies (in-degree = 0).
func (d *DAG) Roots() []string {
	var roots []string
	for _, id := range d.order {
		if len(d.parents[id]) == 0 {
			roots = append(roots, id)
		}
	}
	return roots
}

// Dependents returns the IDs of stages directly downstream of the given stage.
func (d *DAG) Dependents(stageID string) []string {
	return d.children[stageID]
}

// Parents returns the IDs of stages directly upstream of the given stage.
func (d *DAG) Parents(stageID string) []string {
	return d.parents[stageID]
}

// StageIDs returns all stage IDs in insertion order.
func (d *DAG) StageIDs() []string {
	ids := make([]string, len(d.order))
	copy(ids, d.order)
	return ids
}

// Validate checks DAG integrity:
//  1. All declared dependencies exist.
//  2. No cycles exist (Kahn's algorithm).
func (d *DAG) Validate() error {
	// Check that all dependencies reference registered stages.
	for _, id := range d.order {
		for _, depID := range d.parents[id] {
			if _, ok := d.stages[depID]; !ok {
				return fmt.Errorf("%w: stage %q depends on %q", ErrMissingDependency, id, depID)
			}
		}
	}

	// Cycle detection via topological sort (Kahn's algorithm).
	_, err := d.TopologicalOrder()
	return err
}

// TopologicalOrder returns a valid execution order using Kahn's algorithm.
// Returns ErrCycleDetected if the graph contains a cycle.
func (d *DAG) TopologicalOrder() ([]string, error) {
	inDegree := make(map[string]int, len(d.stages))
	for _, id := range d.order {
		inDegree[id] = len(d.parents[id])
	}

	// Seed queue with roots (in-degree 0).
	queue := make([]string, 0, len(d.stages))
	for _, id := range d.order {
		if inDegree[id] == 0 {
			queue = append(queue, id)
		}
	}

	var sorted []string
	for len(queue) > 0 {
		current := queue[0]
		queue = queue[1:]
		sorted = append(sorted, current)

		for _, child := range d.children[current] {
			inDegree[child]--
			if inDegree[child] == 0 {
				queue = append(queue, child)
			}
		}
	}

	if len(sorted) != len(d.stages) {
		return nil, ErrCycleDetected
	}
	return sorted, nil
}
