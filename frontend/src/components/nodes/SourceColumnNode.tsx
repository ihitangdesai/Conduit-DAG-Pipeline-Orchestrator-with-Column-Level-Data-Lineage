// ============================================================================
// SourceColumnNode — Custom React Flow node for source data columns.
// Green accent, database icon, bottom handle only.
// ============================================================================

import { memo } from 'react';
import { Handle, Position, type NodeProps } from '@xyflow/react';

export interface SourceColumnData {
  label: string;
  stageName: string;
  columnName: string;
  isActive: boolean;
  isDimmed: boolean;
  [key: string]: unknown;
}

const SourceColumnNode = memo(({ data }: NodeProps) => {
  const { label, stageName, columnName, isActive, isDimmed } = data as unknown as SourceColumnData;

  return (
    <div
      className={`conduit-node source-node ${isActive ? 'node-active' : ''} ${isDimmed ? 'node-dimmed' : ''}`}
      id={`node-${label}`}
    >
      <div className="node-icon-badge source-badge">
        <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2.5" strokeLinecap="round" strokeLinejoin="round">
          <ellipse cx="12" cy="5" rx="9" ry="3" />
          <path d="M21 12c0 1.66-4 3-9 3s-9-1.34-9-3" />
          <path d="M3 5v14c0 1.66 4 3 9 3s9-1.34 9-3V5" />
        </svg>
      </div>
      <div className="node-content">
        <span className="node-stage-label">{stageName}</span>
        <span className="node-column-name">{columnName}</span>
      </div>
      <Handle
        type="source"
        position={Position.Bottom}
        className="conduit-handle source-handle"
      />
    </div>
  );
});

SourceColumnNode.displayName = 'SourceColumnNode';
export default SourceColumnNode;
