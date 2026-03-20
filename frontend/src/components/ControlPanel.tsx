// ============================================================================
// ControlPanel — Info sidebar, legend, and tracing status display.
// ============================================================================

import { memo } from 'react';
import type { TracingResult } from '../types/lineage';

interface ControlPanelProps {
  runId: string;
  totalNodes: number;
  totalEdges: number;
  selectedNodeId: string | null;
  tracingResult: TracingResult | null;
  onClearSelection: () => void;
}

const ControlPanel = memo(({
  runId,
  totalNodes,
  totalEdges,
  selectedNodeId,
  tracingResult,
  onClearSelection,
}: ControlPanelProps) => {
  return (
    <div className="control-panel" id="control-panel">
      {/* Header */}
      <div className="panel-header">
        <div className="panel-logo">
          <svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round">
            <polyline points="22 12 18 12 15 21 9 3 6 12 2 12" />
          </svg>
          <span className="panel-title">Conduit</span>
        </div>
        <span className="panel-subtitle">Lineage Explorer</span>
      </div>

      {/* Run Info */}
      <div className="panel-section">
        <div className="panel-section-title">Pipeline Run</div>
        <div className="panel-stat">
          <span className="stat-label">Run ID</span>
          <span className="stat-value mono">{runId}</span>
        </div>
        <div className="panel-stat">
          <span className="stat-label">Nodes</span>
          <span className="stat-value">{totalNodes}</span>
        </div>
        <div className="panel-stat">
          <span className="stat-label">Edges</span>
          <span className="stat-value">{totalEdges}</span>
        </div>
      </div>

      {/* Legend */}
      <div className="panel-section">
        <div className="panel-section-title">Node Types</div>
        <div className="legend-item">
          <span className="legend-dot source-dot" />
          <span className="legend-label">Source Column</span>
        </div>
        <div className="legend-item">
          <span className="legend-dot transform-dot" />
          <span className="legend-label">Transform Operation</span>
        </div>
        <div className="legend-item">
          <span className="legend-dot output-dot" />
          <span className="legend-label">Output Column</span>
        </div>
      </div>

      {/* Tracing Info */}
      {selectedNodeId && tracingResult && (
        <div className="panel-section tracing-section">
          <div className="panel-section-title">
            <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2.5" strokeLinecap="round" strokeLinejoin="round">
              <circle cx="11" cy="11" r="8" />
              <path d="m21 21-4.35-4.35" />
            </svg>
            Active Trace
          </div>
          <div className="panel-stat">
            <span className="stat-label">Selected</span>
            <span className="stat-value trace-value">{selectedNodeId.replace('::', '.')}</span>
          </div>
          <div className="panel-stat">
            <span className="stat-label">Lineage Nodes</span>
            <span className="stat-value">{tracingResult.activeNodeIds.size}</span>
          </div>
          <div className="panel-stat">
            <span className="stat-label">Lineage Edges</span>
            <span className="stat-value">{tracingResult.activeEdgeIds.size}</span>
          </div>
          <button
            className="clear-btn"
            onClick={onClearSelection}
            id="clear-selection-btn"
          >
            <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2.5" strokeLinecap="round" strokeLinejoin="round">
              <line x1="18" y1="6" x2="6" y2="18" />
              <line x1="6" y1="6" x2="18" y2="18" />
            </svg>
            Clear Selection
          </button>
        </div>
      )}

      {/* Instructions */}
      {!selectedNodeId && (
        <div className="panel-section instructions-section">
          <div className="panel-section-title">How to Use</div>
          <p className="instruction-text">
            Click any <strong>output column</strong> node to trace its full lineage
            back to the source data columns.
          </p>
          <p className="instruction-text">
            The active lineage path will be highlighted. Click any node or the background 
            to clear.
          </p>
        </div>
      )}
    </div>
  );
});

ControlPanel.displayName = 'ControlPanel';
export default ControlPanel;
