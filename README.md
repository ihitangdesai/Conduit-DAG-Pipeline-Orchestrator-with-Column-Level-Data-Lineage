# Conduit — DAG Pipeline Orchestrator with Column-Level Data Lineage

Conduit is a high-performance DAG (Directed Acyclic Graph) pipeline orchestrator that provides sub-10ms column-level data lineage tracing. It is built to process ETL workloads with robust visualization capabilities.

**Author**: Hitang Desai

## Project Architecture

The project is divided into an execution engine (backend) and an interactive visualization tool (frontend).

### Backend (Go + PostgreSQL)
- **Execution Engine**: Core DAG engine (`pkg/conduit`) for processing records through various transformation stages. It uses concurrent goroutines and buffered channels for pipeline execution and tracks column-level derivations.
- **Lineage Store**: Persistence layer (`pkg/store`) using PostgreSQL to store pipeline runs, stage results, and data lineage edges. It features optimistic concurrency control and optimized recursive CTEs for sub-10ms backward and forward lineage tracing.

### Frontend (React + TypeScript)
- **Lineage Explorer**: A React application (`frontend/`) built with Vite and React Flow. 
- **DAG Visualization**: Dynamically renders complex data pipelines using Dagre for clean, automated top-to-bottom layouts.
- **Interactive Lineage Tracing**: Features an instant (<10ms) BFS-based graph traversal algorithm running in the browser. Clicking on any output column node highlights the entire upstream lineage path in glowing colors while dimming unrelated nodes.
- **Premium Design**: Built with a sleek dark theme, glassmorphism UI elements, and distinct node categories (Source, Transform, Output).

## Getting Started

### Prerequisites
- Go 1.24+
- PostgreSQL 15+
- Node.js 18+ and npm

### Database Setup
1. Create a PostgreSQL database.
2. Apply the schema and queries from `db/schema.sql` and `db/queries.sql`.

### Running the Frontend
```bash
cd frontend
npm install
npm run dev
```

## Features Deep Dive

- **Column-Level Lineage**: Tracks exactly which input columns were responsible for deriving which output columns, mapping transformations granularly.
- **Performance Optimized Visualization**: Sub-10ms rendering using pre-computed adjacency maps, `useMemo`, `useCallback`, and hardware-accelerated CSS transitions so that complex DAG tracking never drops frames.
- **Recursive CTE Backend Queries**: Deep backward and forward graph traversals are resolved efficiently at the database layer.

## License
MIT
