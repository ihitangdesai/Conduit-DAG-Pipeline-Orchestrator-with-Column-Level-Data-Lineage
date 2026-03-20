// ============================================================================
// Conduit — Browser-Side Graph Traversal (< 10ms requirement)
//
// Strategy:
//   1. Pre-compute reverse adjacency map once on data load → O(E)
//   2. BFS backward from clicked node using Map/Set → O(V + E) subgraph
//   3. Typical pipeline (100-500 nodes) traces in < 1ms
// ============================================================================

import type { LineageEdge, AdjacencyMaps, TracingResult } from '../types/lineage';

/**
 * Builds the canonical node ID for a column within a stage.
 * Format: "stageId::columnName"
 */
export function makeNodeId(stageId: string, columnName: string): string {
  return `${stageId}::${columnName}`;
}

/**
 * Builds a unique edge key for the edge lookup map.
 */
export function makeEdgeKey(sourceId: string, targetId: string): string {
  return `${sourceId}→${targetId}`;
}

/**
 * Pre-computes adjacency maps from raw lineage edges.
 * Called ONCE on data load. O(E) time and space.
 *
 * @param edges - Raw lineage edges from the API
 * @returns Pre-computed adjacency structures for O(1) lookups
 */
export function buildAdjacencyMaps(edges: readonly LineageEdge[]): AdjacencyMaps {
  const reverseAdj = new Map<string, Set<string>>();
  const forwardAdj = new Map<string, Set<string>>();
  const edgeLookup = new Map<string, string>();

  for (const edge of edges) {
    const sourceId = makeNodeId(edge.sourceStage, edge.sourceColumn);
    const targetId = makeNodeId(edge.targetStage, edge.targetColumn);

    // Reverse adjacency: target → sources (for backward tracing)
    if (!reverseAdj.has(targetId)) {
      reverseAdj.set(targetId, new Set());
    }
    reverseAdj.get(targetId)!.add(sourceId);

    // Forward adjacency: source → targets (for forward tracing)
    if (!forwardAdj.has(sourceId)) {
      forwardAdj.set(sourceId, new Set());
    }
    forwardAdj.get(sourceId)!.add(targetId);

    // Edge lookup by key
    const edgeKey = makeEdgeKey(sourceId, targetId);
    edgeLookup.set(edgeKey, edge.id);
  }

  return { reverseAdj, forwardAdj, edgeLookup };
}

/**
 * BFS backward tracing: given a starting node, finds ALL upstream
 * ancestor nodes and the edges connecting them.
 *
 * Performance: O(V + E) for the reachable subgraph.
 * For typical pipelines (< 500 nodes), this runs in < 1ms.
 *
 * @param startNodeId - The node to trace backward from (typically an output column)
 * @param adjacency   - Pre-computed adjacency maps
 * @returns TracingResult with sets of active node and edge IDs
 */
export function traceLineageBackward(
  startNodeId: string,
  adjacency: AdjacencyMaps,
): TracingResult {
  const activeNodeIds = new Set<string>();
  const activeEdgeIds = new Set<string>();

  // BFS queue
  const queue: string[] = [startNodeId];
  activeNodeIds.add(startNodeId);

  while (queue.length > 0) {
    const current = queue.shift()!;
    const parents = adjacency.reverseAdj.get(current);

    if (!parents) continue;

    for (const parentId of parents) {
      // Record the edge
      const edgeKey = makeEdgeKey(parentId, current);
      const edgeId = adjacency.edgeLookup.get(edgeKey);
      if (edgeId) {
        activeEdgeIds.add(edgeId);
      }

      // Enqueue parent if not visited
      if (!activeNodeIds.has(parentId)) {
        activeNodeIds.add(parentId);
        queue.push(parentId);
      }
    }
  }

  return { activeNodeIds, activeEdgeIds };
}

/**
 * BFS forward tracing: given a starting node, finds ALL downstream
 * descendant nodes and the edges connecting them.
 *
 * @param startNodeId - The node to trace forward from (typically a source column)
 * @param adjacency   - Pre-computed adjacency maps
 * @returns TracingResult with sets of active node and edge IDs
 */
export function traceLineageForward(
  startNodeId: string,
  adjacency: AdjacencyMaps,
): TracingResult {
  const activeNodeIds = new Set<string>();
  const activeEdgeIds = new Set<string>();

  const queue: string[] = [startNodeId];
  activeNodeIds.add(startNodeId);

  while (queue.length > 0) {
    const current = queue.shift()!;
    const children = adjacency.forwardAdj.get(current);

    if (!children) continue;

    for (const childId of children) {
      const edgeKey = makeEdgeKey(current, childId);
      const edgeId = adjacency.edgeLookup.get(edgeKey);
      if (edgeId) {
        activeEdgeIds.add(edgeId);
      }

      if (!activeNodeIds.has(childId)) {
        activeNodeIds.add(childId);
        queue.push(childId);
      }
    }
  }

  return { activeNodeIds, activeEdgeIds };
}
