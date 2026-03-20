// ============================================================================
// Conduit — useLineageGraph Hook
//
// Fetches lineage graph data for a pipeline run, pre-computes adjacency
// maps for O(1) lookups, and provides a tracing callback.
// Ships with realistic mock data for demo (ETL pipeline with 3 tiers).
// ============================================================================

import { useState, useEffect, useMemo, useCallback } from 'react';
import type {
  LineageEdge,
  StageInfo,
  GraphNode,
  NodeCategory,
  LineageGraphData,
  AdjacencyMaps,
  TracingResult,
} from '../types/lineage';
import {
  makeNodeId,
  buildAdjacencyMaps,
  traceLineageBackward,
  traceLineageForward,
} from '../utils/graphTraversal';

// ============================================================================
// Mock Data — Realistic ETL Pipeline
// ============================================================================

const MOCK_STAGES: StageInfo[] = [
  { id: 's1', runId: 'run-001', stageId: 'csv_ingest',      stageName: 'CSV Ingest',         recordsProcessed: 50000, durationMs: 120, ordinal: 0 },
  { id: 's2', runId: 'run-001', stageId: 'api_fetch',        stageName: 'API Fetch',          recordsProcessed: 12000, durationMs: 340, ordinal: 0 },
  { id: 's3', runId: 'run-001', stageId: 'db_extract',       stageName: 'DB Extract',         recordsProcessed: 80000, durationMs: 95,  ordinal: 0 },
  { id: 's4', runId: 'run-001', stageId: 'clean_normalize',  stageName: 'Clean & Normalize',  recordsProcessed: 142000, durationMs: 210, ordinal: 1 },
  { id: 's5', runId: 'run-001', stageId: 'join_enrich',      stageName: 'Join & Enrich',      recordsProcessed: 50000, durationMs: 180, ordinal: 2 },
  { id: 's6', runId: 'run-001', stageId: 'aggregate',        stageName: 'Aggregate',          recordsProcessed: 5000,  durationMs: 75,  ordinal: 3 },
  { id: 's7', runId: 'run-001', stageId: 'output_sink',      stageName: 'Output Sink',        recordsProcessed: 5000,  durationMs: 45,  ordinal: 4 },
];

const MOCK_EDGES: LineageEdge[] = [
  // CSV Ingest → Clean & Normalize
  { id: 'e01', runId: 'run-001', sourceStage: 'csv_ingest', sourceColumn: 'raw_name',      targetStage: 'clean_normalize', targetColumn: 'cleaned_name' },
  { id: 'e02', runId: 'run-001', sourceStage: 'csv_ingest', sourceColumn: 'raw_email',     targetStage: 'clean_normalize', targetColumn: 'normalized_email' },
  { id: 'e03', runId: 'run-001', sourceStage: 'csv_ingest', sourceColumn: 'raw_phone',     targetStage: 'clean_normalize', targetColumn: 'formatted_phone' },
  { id: 'e04', runId: 'run-001', sourceStage: 'csv_ingest', sourceColumn: 'raw_address',   targetStage: 'clean_normalize', targetColumn: 'parsed_address' },

  // API Fetch → Clean & Normalize
  { id: 'e05', runId: 'run-001', sourceStage: 'api_fetch', sourceColumn: 'api_company_name',  targetStage: 'clean_normalize', targetColumn: 'cleaned_company' },
  { id: 'e06', runId: 'run-001', sourceStage: 'api_fetch', sourceColumn: 'api_revenue',       targetStage: 'clean_normalize', targetColumn: 'normalized_revenue' },
  { id: 'e07', runId: 'run-001', sourceStage: 'api_fetch', sourceColumn: 'api_industry',      targetStage: 'clean_normalize', targetColumn: 'industry_code' },

  // DB Extract → Clean & Normalize
  { id: 'e08', runId: 'run-001', sourceStage: 'db_extract', sourceColumn: 'user_id',       targetStage: 'clean_normalize', targetColumn: 'canonical_user_id' },
  { id: 'e09', runId: 'run-001', sourceStage: 'db_extract', sourceColumn: 'signup_date',   targetStage: 'clean_normalize', targetColumn: 'normalized_signup_ts' },
  { id: 'e10', runId: 'run-001', sourceStage: 'db_extract', sourceColumn: 'account_type',  targetStage: 'clean_normalize', targetColumn: 'account_tier' },

  // Clean & Normalize → Join & Enrich
  { id: 'e11', runId: 'run-001', sourceStage: 'clean_normalize', sourceColumn: 'cleaned_name',       targetStage: 'join_enrich', targetColumn: 'full_name' },
  { id: 'e12', runId: 'run-001', sourceStage: 'clean_normalize', sourceColumn: 'normalized_email',   targetStage: 'join_enrich', targetColumn: 'contact_email' },
  { id: 'e13', runId: 'run-001', sourceStage: 'clean_normalize', sourceColumn: 'cleaned_company',    targetStage: 'join_enrich', targetColumn: 'company_name' },
  { id: 'e14', runId: 'run-001', sourceStage: 'clean_normalize', sourceColumn: 'normalized_revenue', targetStage: 'join_enrich', targetColumn: 'annual_revenue' },
  { id: 'e15', runId: 'run-001', sourceStage: 'clean_normalize', sourceColumn: 'canonical_user_id',  targetStage: 'join_enrich', targetColumn: 'user_id' },
  { id: 'e16', runId: 'run-001', sourceStage: 'clean_normalize', sourceColumn: 'account_tier',       targetStage: 'join_enrich', targetColumn: 'account_level' },
  { id: 'e17', runId: 'run-001', sourceStage: 'clean_normalize', sourceColumn: 'industry_code',      targetStage: 'join_enrich', targetColumn: 'industry_segment' },

  // Join & Enrich → Aggregate
  { id: 'e18', runId: 'run-001', sourceStage: 'join_enrich', sourceColumn: 'full_name',         targetStage: 'aggregate', targetColumn: 'customer_name' },
  { id: 'e19', runId: 'run-001', sourceStage: 'join_enrich', sourceColumn: 'annual_revenue',    targetStage: 'aggregate', targetColumn: 'total_revenue' },
  { id: 'e20', runId: 'run-001', sourceStage: 'join_enrich', sourceColumn: 'industry_segment',  targetStage: 'aggregate', targetColumn: 'sector' },
  { id: 'e21', runId: 'run-001', sourceStage: 'join_enrich', sourceColumn: 'account_level',     targetStage: 'aggregate', targetColumn: 'tier_distribution' },
  { id: 'e22', runId: 'run-001', sourceStage: 'join_enrich', sourceColumn: 'company_name',      targetStage: 'aggregate', targetColumn: 'org_name' },

  // Aggregate → Output Sink
  { id: 'e23', runId: 'run-001', sourceStage: 'aggregate', sourceColumn: 'customer_name',     targetStage: 'output_sink', targetColumn: 'report_customer' },
  { id: 'e24', runId: 'run-001', sourceStage: 'aggregate', sourceColumn: 'total_revenue',     targetStage: 'output_sink', targetColumn: 'report_revenue' },
  { id: 'e25', runId: 'run-001', sourceStage: 'aggregate', sourceColumn: 'sector',            targetStage: 'output_sink', targetColumn: 'report_sector' },
  { id: 'e26', runId: 'run-001', sourceStage: 'aggregate', sourceColumn: 'tier_distribution', targetStage: 'output_sink', targetColumn: 'report_tiers' },
  { id: 'e27', runId: 'run-001', sourceStage: 'aggregate', sourceColumn: 'org_name',          targetStage: 'output_sink', targetColumn: 'report_org' },
];

// ============================================================================
// Node Extraction & Category Assignment
// ============================================================================

function extractNodes(
  edges: readonly LineageEdge[],
  stages: readonly StageInfo[],
): GraphNode[] {
  const stageMap = new Map(stages.map(s => [s.stageId, s]));
  const nodeMap = new Map<string, GraphNode>();

  // Collect all unique columns from edges
  const allSources = new Set<string>();
  const allTargets = new Set<string>();

  for (const edge of edges) {
    const srcId = makeNodeId(edge.sourceStage, edge.sourceColumn);
    const tgtId = makeNodeId(edge.targetStage, edge.targetColumn);
    allSources.add(srcId);
    allTargets.add(tgtId);

    if (!nodeMap.has(srcId)) {
      nodeMap.set(srcId, {
        id: srcId,
        stageId: edge.sourceStage,
        columnName: edge.sourceColumn,
        stageName: stageMap.get(edge.sourceStage)?.stageName ?? edge.sourceStage,
        category: 'source', // tentative, refined below
      });
    }

    if (!nodeMap.has(tgtId)) {
      nodeMap.set(tgtId, {
        id: tgtId,
        stageId: edge.targetStage,
        columnName: edge.targetColumn,
        stageName: stageMap.get(edge.targetStage)?.stageName ?? edge.targetStage,
        category: 'output', // tentative
      });
    }
  }

  // Categorize nodes:
  // - Source: appears as source but never as target (leaf inputs)
  // - Output: appears as target but never as source (leaf outputs)
  // - Transform: appears as both source and target (intermediate)
  const nodes: GraphNode[] = [];
  for (const [id, node] of nodeMap) {
    const isSource = allSources.has(id);
    const isTarget = allTargets.has(id);

    let category: NodeCategory;
    if (isSource && !isTarget) {
      category = 'source';
    } else if (isTarget && !isSource) {
      category = 'output';
    } else {
      category = 'transform';
    }

    nodes.push({ ...node, category });
  }

  return nodes;
}

// ============================================================================
// Hook
// ============================================================================

export interface UseLineageGraphReturn extends LineageGraphData {
  traceBackward: (nodeId: string) => TracingResult;
  traceForward: (nodeId: string) => TracingResult;
}

export function useLineageGraph(_runId?: string): UseLineageGraphReturn {
  const [isLoading, setIsLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [rawEdges, setRawEdges] = useState<LineageEdge[]>([]);
  const [rawStages, setRawStages] = useState<StageInfo[]>([]);

  // Simulate API fetch — in production, replace with actual fetch call
  useEffect(() => {
    const fetchData = async () => {
      try {
        setIsLoading(true);

        // Production: uncomment and use real API
        // const response = await fetch(`/api/runs/${runId}/lineage`);
        // const payload: LineageGraphPayload = await response.json();
        // setRawEdges(payload.edges);
        // setRawStages(payload.stages);

        // Demo: use mock data with slight delay to simulate network
        await new Promise(resolve => setTimeout(resolve, 300));
        setRawEdges(MOCK_EDGES);
        setRawStages(MOCK_STAGES);
        setError(null);
      } catch (err) {
        setError(err instanceof Error ? err.message : 'Failed to fetch lineage data');
      } finally {
        setIsLoading(false);
      }
    };

    fetchData();
  }, [_runId]);

  // Pre-compute adjacency maps — O(E), done once when data changes
  const adjacency: AdjacencyMaps = useMemo(() => {
    if (rawEdges.length === 0) {
      return {
        reverseAdj: new Map(),
        forwardAdj: new Map(),
        edgeLookup: new Map(),
      };
    }
    return buildAdjacencyMaps(rawEdges);
  }, [rawEdges]);

  // Extract and categorize nodes — done once when data changes
  const nodes = useMemo(() => extractNodes(rawEdges, rawStages), [rawEdges, rawStages]);

  // Stage lookup map
  const stageMap = useMemo(
    () => new Map(rawStages.map(s => [s.stageId, s])),
    [rawStages],
  );

  // Stable tracing callbacks — no re-creation unless adjacency changes
  const traceBackward = useCallback(
    (nodeId: string): TracingResult => traceLineageBackward(nodeId, adjacency),
    [adjacency],
  );

  const traceForward = useCallback(
    (nodeId: string): TracingResult => traceLineageForward(nodeId, adjacency),
    [adjacency],
  );

  return {
    nodes,
    edges: rawEdges,
    adjacency,
    stages: stageMap,
    isLoading,
    error,
    traceBackward,
    traceForward,
  };
}
