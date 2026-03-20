package conduit

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// Engine orchestrates the concurrent execution of a pipeline DAG.
// It is safe to create multiple Engine instances for concurrent pipeline runs.
type Engine struct {
	dag     *DAG
	config  EngineConfig
	lineage *LineageGraph
}

// NewEngine creates a new execution engine for the given DAG and config.
func NewEngine(dag *DAG, config EngineConfig) *Engine {
	if config.ChannelBufferSize <= 0 {
		config.ChannelBufferSize = 1024
	}
	return &Engine{
		dag:     dag,
		config:  config,
		lineage: NewLineageGraph(),
	}
}

// Run executes the pipeline with the given input data.
//
// Channel wiring:
//
//	Each stage reads from its INPUT channel and writes to its RAW OUTPUT channel.
//	Fan-out goroutines read from the raw output and broadcast to all children's
//	input channels. After ALL fan-out writing is done for a parent, a closer
//	goroutine closes the child's input channel (once all parents' fan-outs finish).
func (e *Engine) Run(ctx context.Context, inputData []Record) (*PipelineResult, error) {
	pipelineStart := time.Now()

	// 1. Validate the DAG.
	topoOrder, err := e.dag.TopologicalOrder()
	if err != nil {
		return nil, fmt.Errorf("dag validation failed: %w", err)
	}

	// 2. Cancellable context.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	// 3. Create per-stage channels.
	stageIn := make(map[string]chan Record, len(topoOrder))
	stageRawOut := make(map[string]chan Record, len(topoOrder))

	for _, id := range topoOrder {
		stageIn[id] = make(chan Record, e.config.ChannelBufferSize)
		stageRawOut[id] = make(chan Record, e.config.ChannelBufferSize)
	}

	// 4. Set up fan-out + child-input closing.
	//
	// fanOutDone[stageID] is closed AFTER the fan-out goroutine for stageID
	// has finished forwarding all records from rawOut to children.
	//
	// For each non-root child, we wait for ALL of its parents' fanOutDone
	// channels to close before closing the child's input channel.
	fanOutDone := make(map[string]chan struct{}, len(topoOrder))
	for _, id := range topoOrder {
		fanOutDone[id] = make(chan struct{})
	}

	var fanWg sync.WaitGroup

	for _, id := range topoOrder {
		children := e.dag.Dependents(id)

		if len(children) == 0 {
			// Leaf: drain raw output, then signal done.
			fanWg.Add(1)
			go func(rawOut <-chan Record, done chan struct{}) {
				defer fanWg.Done()
				defer close(done)
				for range rawOut {
				}
			}(stageRawOut[id], fanOutDone[id])

		} else if len(children) == 1 {
			// Single child: forward directly, then signal done.
			fanWg.Add(1)
			go func(rawOut <-chan Record, childIn chan Record, done chan struct{}) {
				defer fanWg.Done()
				defer close(done)
				for rec := range rawOut {
					select {
					case <-ctx.Done():
						return
					case childIn <- rec:
					}
				}
			}(stageRawOut[id], stageIn[children[0]], fanOutDone[id])

		} else {
			// Multi-child: broadcast to all children, then signal done.
			fanWg.Add(1)
			go func(rawOut <-chan Record, childIDs []string, done chan struct{}) {
				defer fanWg.Done()
				defer close(done)
				for rec := range rawOut {
					for _, cid := range childIDs {
						cp := make(Record, len(rec))
						for k, v := range rec {
							cp[k] = v
						}
						select {
						case <-ctx.Done():
							return
						case stageIn[cid] <- cp:
						}
					}
				}
			}(stageRawOut[id], children, fanOutDone[id])
		}
	}

	// Close each non-root stage's input channel once ALL of its parents'
	// fan-outs are complete.
	for _, id := range topoOrder {
		parents := e.dag.Parents(id)
		if len(parents) == 0 {
			continue // root — closed by feeder
		}
		go func(stageID string, parentIDs []string) {
			for _, pid := range parentIDs {
				<-fanOutDone[pid]
			}
			close(stageIn[stageID])
		}(id, parents)
	}

	// 5. Feed input data into root stages.
	var feedWg sync.WaitGroup
	roots := e.dag.Roots()
	for _, rootID := range roots {
		feedWg.Add(1)
		go func(ch chan Record) {
			defer feedWg.Done()
			defer close(ch)
			for _, rec := range inputData {
				select {
				case <-ctx.Done():
					return
				case ch <- rec:
				}
			}
		}(stageIn[rootID])
	}

	// 6. Launch stage goroutines.
	var semaphore chan struct{}
	if e.config.MaxParallelStages > 0 {
		semaphore = make(chan struct{}, e.config.MaxParallelStages)
	}

	results := make(map[string]*StageResult, len(topoOrder))
	var resultsMu sync.Mutex
	var stageWg sync.WaitGroup
	var firstErr atomic.Value

	for _, id := range topoOrder {
		stage, _ := e.dag.GetStage(id)
		inCh := stageIn[id]
		rawOutCh := stageRawOut[id]

		stageWg.Add(1)
		go func(s *Stage, in <-chan Record, rawOut chan Record) {
			defer stageWg.Done()
			defer close(rawOut) // triggers fan-out goroutine to finish

			// Acquire semaphore slot if configured.
			if semaphore != nil {
				select {
				case <-ctx.Done():
					return
				case semaphore <- struct{}{}:
					defer func() { <-semaphore }()
				}
			}

			// Execute with record counting.
			start := time.Now()
			var count int64

			countedOut := make(chan Record, e.config.ChannelBufferSize)
			var counterWg sync.WaitGroup
			counterWg.Add(1)
			go func() {
				defer counterWg.Done()
				for rec := range countedOut {
					atomic.AddInt64(&count, 1)
					select {
					case <-ctx.Done():
						return
					case rawOut <- rec:
					}
				}
			}()

			transformErr := s.Transform(ctx, in, countedOut, e.lineage)
			close(countedOut)
			counterWg.Wait()

			result := &StageResult{
				StageID:          s.ID,
				RecordsProcessed: atomic.LoadInt64(&count),
				Duration:         time.Since(start),
				Err:              transformErr,
			}

			resultsMu.Lock()
			results[s.ID] = result
			resultsMu.Unlock()

			if transformErr != nil {
				firstErr.CompareAndSwap(nil, transformErr)
				cancel()
			}
		}(stage, inCh, rawOutCh)
	}

	// Wait for everything.
	feedWg.Wait()
	stageWg.Wait()
	fanWg.Wait()

	// 7. Build result.
	pipelineResult := &PipelineResult{
		StageResults: results,
		Lineage:      e.lineage,
		Duration:     time.Since(pipelineStart),
	}

	if errVal := firstErr.Load(); errVal != nil {
		return pipelineResult, errVal.(error)
	}

	return pipelineResult, nil
}
