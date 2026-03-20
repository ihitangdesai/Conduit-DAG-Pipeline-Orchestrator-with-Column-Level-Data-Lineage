// ============================================================================
// LineageExplorer — Main React Flow canvas for DAG visualization.
//
// Key performance optimizations:
//   - useMemo for node/edge styling: only recomputes when selection changes
//   - useCallback for all event handlers: prevents child re-renders
//   - CSS transitions for opacity/color: no React re-render for visual changes
//   - Dagre auto-layout computed once when graph data changes
// ============================================================================

import { useCallback, useMemo, useState } from 'react';
import {
  ReactFlow,
  Background,
  Controls,
  MiniMap,
  type Node,
  type Edge,
  type NodeTypes,
  BackgroundVariant,
  useReactFlow,
  ReactFlowProvider,
} from '@xyflow/react';
import '@xyflow/react/dist/style.css';
import dagre from 'dagre';

import SourceColumnNode from './nodes/SourceColumnNode';
import TransformNode from './nodes/TransformNode';
import OutputColumnNode from './nodes/OutputColumnNode';
import ControlPanel from './ControlPanel';
import { useLineageGraph } from '../hooks/useLineageGraph';
import type { GraphNode, TracingResult } from '../types/lineage';
import { makeNodeId } from '../utils/graphTraversal';

// ============================================================================
// Constants
// ============================================================================

const NODE_WIDTH = 220;
const NODE_HEIGHT = 72;

const NODE_TYPES: NodeTypes = {
  source: SourceColumnNode,
  transform: TransformNode,
  output: OutputColumnNode,
};

// ============================================================================
// Dagre Layout
// ============================================================================

function getLayoutedElements(
  graphNodes: readonly GraphNode[],
  edges: { id: string; source: string; target: string }[],
): { nodes: Node[]; edges: Edge[] } {
  const g = new dagre.graphlib.Graph();
  g.setDefaultEdgeLabel(() => ({}));
  g.setGraph({
    rankdir: 'TB',
    nodesep: 30,
    ranksep: 100,
    marginx: 40,
    marginy: 40,
  });

  // Add nodes to dagre
  for (const node of graphNodes) {
    g.setNode(node.id, { width: NODE_WIDTH, height: NODE_HEIGHT });
  }

  // Add edges to dagre
  for (const edge of edges) {
    g.setEdge(edge.source, edge.target);
  }

  dagre.layout(g);

  // Convert dagre positions to React Flow nodes
  const layoutedNodes: Node[] = graphNodes.map((node) => {
    const dagreNode = g.node(node.id);
    return {
      id: node.id,
      type: node.category,
      position: {
        x: dagreNode.x - NODE_WIDTH / 2,
        y: dagreNode.y - NODE_HEIGHT / 2,
      },
      data: {
        label: node.id,
        stageName: node.stageName,
        columnName: node.columnName,
        isActive: false,
        isDimmed: false,
      },
    };
  });

  const layoutedEdges: Edge[] = edges.map((e) => ({
    ...e,
    type: 'smoothstep',
    animated: false,
  }));

  return { nodes: layoutedNodes, edges: layoutedEdges };
}

// ============================================================================
// Inner Component (needs ReactFlowProvider context)
// ============================================================================

function LineageExplorerInner() {
  const { nodes: graphNodes, edges: rawEdges, isLoading, error, traceBackward } = useLineageGraph('run-001');
  const [selectedNodeId, setSelectedNodeId] = useState<string | null>(null);
  const [tracingResult, setTracingResult] = useState<TracingResult | null>(null);
  const { fitView } = useReactFlow();

  // Build React Flow edges from raw lineage edges
  const rfEdges = useMemo(() => {
    return rawEdges.map((edge) => ({
      id: edge.id,
      source: makeNodeId(edge.sourceStage, edge.sourceColumn),
      target: makeNodeId(edge.targetStage, edge.targetColumn),
    }));
  }, [rawEdges]);

  // Compute Dagre layout — only recomputes when graph data changes
  const { nodes: layoutedNodes, edges: layoutedEdges } = useMemo(
    () => getLayoutedElements(graphNodes, rfEdges),
    [graphNodes, rfEdges],
  );

  // Apply highlighting styles based on tracing result
  const styledNodes = useMemo<Node[]>(() => {
    if (!tracingResult || !selectedNodeId) {
      return layoutedNodes.map((n) => ({
        ...n,
        data: { ...n.data, isActive: false, isDimmed: false },
      }));
    }

    return layoutedNodes.map((n) => ({
      ...n,
      data: {
        ...n.data,
        isActive: tracingResult.activeNodeIds.has(n.id),
        isDimmed: !tracingResult.activeNodeIds.has(n.id),
      },
    }));
  }, [layoutedNodes, tracingResult, selectedNodeId]);

  const styledEdges = useMemo<Edge[]>(() => {
    if (!tracingResult || !selectedNodeId) {
      return layoutedEdges.map((e) => ({
        ...e,
        className: '',
        animated: false,
        style: {},
      }));
    }

    return layoutedEdges.map((e) => {
      const isActive = tracingResult.activeEdgeIds.has(e.id);
      return {
        ...e,
        className: isActive ? 'edge-active' : 'edge-dimmed',
        animated: isActive,
        style: isActive
          ? { stroke: '#00e5ff', strokeWidth: 2.5 }
          : { stroke: 'rgba(255,255,255,0.06)', strokeWidth: 1 },
      };
    });
  }, [layoutedEdges, tracingResult, selectedNodeId]);

  // Click handler for nodes — triggers lineage tracing
  const onNodeClick = useCallback(
    (_event: React.MouseEvent, node: Node) => {
      if (selectedNodeId === node.id) {
        // Deselect on re-click
        setSelectedNodeId(null);
        setTracingResult(null);
        return;
      }

      const result = traceBackward(node.id);
      setSelectedNodeId(node.id);
      setTracingResult(result);
    },
    [selectedNodeId, traceBackward],
  );

  // Click on background clears selection
  const onPaneClick = useCallback(() => {
    setSelectedNodeId(null);
    setTracingResult(null);
  }, []);

  // Fit view on initial load
  const onInit = useCallback(() => {
    setTimeout(() => fitView({ padding: 0.15, duration: 600 }), 100);
  }, [fitView]);

  // Loading state
  if (isLoading) {
    return (
      <div className="loading-container" id="loading-state">
        <div className="loading-spinner" />
        <p className="loading-text">Loading lineage graph...</p>
      </div>
    );
  }

  // Error state
  if (error) {
    return (
      <div className="error-container" id="error-state">
        <svg width="48" height="48" viewBox="0 0 24 24" fill="none" stroke="#ff5252" strokeWidth="1.5">
          <circle cx="12" cy="12" r="10" />
          <line x1="15" y1="9" x2="9" y2="15" />
          <line x1="9" y1="9" x2="15" y2="15" />
        </svg>
        <p className="error-text">{error}</p>
      </div>
    );
  }

  return (
    <div className="explorer-layout" id="lineage-explorer">
      <ControlPanel
        runId="run-001"
        totalNodes={graphNodes.length}
        totalEdges={rawEdges.length}
        selectedNodeId={selectedNodeId}
        tracingResult={tracingResult}
        onClearSelection={onPaneClick}
      />
      <div className="flow-container">
        <ReactFlow
          nodes={styledNodes}
          edges={styledEdges}
          nodeTypes={NODE_TYPES}
          onNodeClick={onNodeClick}
          onPaneClick={onPaneClick}
          onInit={onInit}
          fitView
          minZoom={0.2}
          maxZoom={2}
          proOptions={{ hideAttribution: true }}
          defaultEdgeOptions={{
            type: 'smoothstep',
            style: { stroke: 'rgba(255,255,255,0.15)', strokeWidth: 1.2 },
          }}
        >
          <Background
            variant={BackgroundVariant.Dots}
            gap={24}
            size={1}
            color="rgba(255,255,255,0.04)"
          />
          <Controls className="flow-controls" />
          <MiniMap
            className="flow-minimap"
            nodeColor={(node) => {
              switch (node.type) {
                case 'source': return '#00e676';
                case 'transform': return '#b388ff';
                case 'output': return '#00e5ff';
                default: return '#555';
              }
            }}
            maskColor="rgba(0, 0, 0, 0.7)"
          />
        </ReactFlow>
      </div>
    </div>
  );
}

// ============================================================================
// Exported Component (with ReactFlowProvider wrapper)
// ============================================================================

export default function LineageExplorer() {
  return (
    <ReactFlowProvider>
      <LineageExplorerInner />
    </ReactFlowProvider>
  );
}
