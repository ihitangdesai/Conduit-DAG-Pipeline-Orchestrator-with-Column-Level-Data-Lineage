// ============================================================================
// OutputColumnNode — Custom React Flow node for output columns.
// Cyan accent, target icon, top handle only. Clickable for lineage tracing.
// ============================================================================

import { memo } from 'react';
import { Handle, Position, type NodeProps } from '@xyflow/react';

export interface OutputColumnData {
  label: string;
  stageName: string;
  columnName: string;
  isActive: boolean;
  isDimmed: boolean;
  [key: string]: unknown;
}

const OutputColumnNode = memo(({ data }: NodeProps) => {
  const { label, stageName, columnName, isActive, isDimmed } = data as unknown as OutputColumnData;

  return (
    <div
      className={`conduit-node output-node ${isActive ? 'node-active' : ''} ${isDimmed ? 'node-dimmed' : ''}`}
      id={`node-${label}`}
    >
      <Handle
        type="target"
        position={Position.Top}
        className="conduit-handle output-handle"
      />
      <div className="node-icon-badge output-badge">
        <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2.5" strokeLinecap="round" strokeLinejoin="round">
          <circle cx="12" cy="12" r="10" />
          <circle cx="12" cy="12" r="6" />
          <circle cx="12" cy="12" r="2" />
        </svg>
      </div>
      <div className="node-content">
        <span className="node-stage-label">{stageName}</span>
        <span className="node-column-name">{columnName}</span>
      </div>
      <div className="node-click-hint">Click to trace lineage</div>
    </div>
  );
});

OutputColumnNode.displayName = 'OutputColumnNode';
export default OutputColumnNode;
