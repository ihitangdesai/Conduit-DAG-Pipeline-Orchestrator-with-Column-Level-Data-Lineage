// ============================================================================
// TransformNode — Custom React Flow node for transform operations.
// Purple/violet accent, gear icon, handles on top and bottom.
// ============================================================================

import { memo } from 'react';
import { Handle, Position, type NodeProps } from '@xyflow/react';

export interface TransformNodeData {
  label: string;
  stageName: string;
  columnName: string;
  isActive: boolean;
  isDimmed: boolean;
  [key: string]: unknown;
}

const TransformNode = memo(({ data }: NodeProps) => {
  const { label, stageName, columnName, isActive, isDimmed } = data as unknown as TransformNodeData;

  return (
    <div
      className={`conduit-node transform-node ${isActive ? 'node-active' : ''} ${isDimmed ? 'node-dimmed' : ''}`}
      id={`node-${label}`}
    >
      <Handle
        type="target"
        position={Position.Top}
        className="conduit-handle transform-handle"
      />
      <div className="node-icon-badge transform-badge">
        <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2.5" strokeLinecap="round" strokeLinejoin="round">
          <circle cx="12" cy="12" r="3" />
          <path d="M19.4 15a1.65 1.65 0 0 0 .33 1.82l.06.06a2 2 0 0 1-2.83 2.83l-.06-.06a1.65 1.65 0 0 0-1.82-.33 1.65 1.65 0 0 0-1 1.51V21a2 2 0 0 1-4 0v-.09A1.65 1.65 0 0 0 9 19.4a1.65 1.65 0 0 0-1.82.33l-.06.06a2 2 0 0 1-2.83-2.83l.06-.06A1.65 1.65 0 0 0 4.68 15a1.65 1.65 0 0 0-1.51-1H3a2 2 0 0 1 0-4h.09A1.65 1.65 0 0 0 4.6 9a1.65 1.65 0 0 0-.33-1.82l-.06-.06a2 2 0 0 1 2.83-2.83l.06.06A1.65 1.65 0 0 0 9 4.68a1.65 1.65 0 0 0 1-1.51V3a2 2 0 0 1 4 0v.09a1.65 1.65 0 0 0 1 1.51 1.65 1.65 0 0 0 1.82-.33l.06-.06a2 2 0 0 1 2.83 2.83l-.06.06A1.65 1.65 0 0 0 19.4 9a1.65 1.65 0 0 0 1.51 1H21a2 2 0 0 1 0 4h-.09a1.65 1.65 0 0 0-1.51 1z" />
        </svg>
      </div>
      <div className="node-content">
        <span className="node-stage-label">{stageName}</span>
        <span className="node-column-name">{columnName}</span>
      </div>
      <Handle
        type="source"
        position={Position.Bottom}
        className="conduit-handle transform-handle"
      />
    </div>
  );
});

TransformNode.displayName = 'TransformNode';
export default TransformNode;
