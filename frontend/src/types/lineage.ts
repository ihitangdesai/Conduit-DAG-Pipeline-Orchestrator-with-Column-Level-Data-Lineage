
// ============================================================================
// Conduit — TypeScript Interfaces for Column-Level Lineage Graph
// Mirrors Go backend models: store.LineageEdgeRow, store.StageResultRow
// ============================================================================

/**
 * A single directed edge in the column lineage graph.
 * source_column → target_column within a pipeline run.
 * Mirrors the `column_lineage` PostgreSQL table / Go `LineageEdgeRow`.
 */
export interface LineageEdge {
  readonly id: string;
  readonly runId: string;
  readonly sourceStage: string;
  readonly sourceColumn: string;
  readonly targetStage: string;
  readonly targetColumn: string;
  readonly depth?: number; // populated by recursive CTE traversal
}

/**
 * Metadata for a pipeline transform stage.
 * Mirrors the `transform_stages` table / Go `StageResultRow`.
 */
export interface StageInfo {
  readonly id: string;
  readonly runId: string;
  readonly stageId: string;
  readonly stageName: string;
  readonly recordsProcessed: number;
  readonly durationMs: number;
  readonly ordinal: number;
  readonly errorMessage?: string;
}

/**
 * The discriminated node type for visual differentiation in the DAG.
 */
export type NodeCategory = 'source' | 'transform' | 'output';

/**
 * A graph node representing a column within a specific stage.
 * The `id` format is `${stageId}::${columnName}` for uniqueness.
 */
export interface GraphNode {
  readonly id: string;
  readonly stageId: string;
  readonly columnName: string;
  readonly stageName: string;
  readonly category: NodeCategory;
}

/**
 * Complete API response payload for a pipeline run's lineage graph.
 * Returned by GET /api/runs/{runId}/lineage
 */
export interface LineageGraphPayload {
  readonly runId: string;
  readonly runName: string;
  readonly edges: readonly LineageEdge[];
  readonly stages: readonly StageInfo[];
}

/**
 * Pre-computed adjacency structures for O(1) graph lookups.
 * Built once on data load; enables <10ms backward tracing.
 */
export interface AdjacencyMaps {
  /** Reverse adjacency: targetNodeId → Set of sourceNodeIds */
  readonly reverseAdj: ReadonlyMap<string, ReadonlySet<string>>;
  /** Forward adjacency: sourceNodeId → Set of targetNodeIds */
  readonly forwardAdj: ReadonlyMap<string, ReadonlySet<string>>;
  /** Edge lookup: "sourceId→targetId" → edgeId */
  readonly edgeLookup: ReadonlyMap<string, string>;
}

/**
 * Result of a lineage tracing operation — identifies the active path.
 */
export interface TracingResult {
  /** Node IDs in the traced lineage path */
  readonly activeNodeIds: ReadonlySet<string>;
  /** Edge IDs in the traced lineage path */
  readonly activeEdgeIds: ReadonlySet<string>;
}

/**
 * Data returned by the useLineageGraph hook.
 */
export interface LineageGraphData {
  readonly nodes: readonly GraphNode[];
  readonly edges: readonly LineageEdge[];
  readonly adjacency: AdjacencyMaps;
  readonly stages: ReadonlyMap<string, StageInfo>;
  readonly isLoading: boolean;
  readonly error: string | null;
}
