# daggo

A lightweight, embeddable DAG execution engine for Go.

daggo validates a graph, advances nodes, evaluates conditions and maps inputs and outputs. It uses in-memory state and does not require a database, message queue, HTTP server, or background goroutines.

## Packages

- `pkg/scenario` defines graphs, node types, mappings and validation.
- `pkg/dag_engine` holds task state and advances the graph.

## Usage

Create a `scenario.Version` with a start, an end, nodes, edges and node types. Call `Validate` before execution. Create a `dag_engine.Task` and call `Advance`. Business nodes become queued. Run each ready node in the host application and call `Complete` with its result. The engine advances downstream nodes. See the tests and example definitions for complete graphs.

The host is responsible for execution, concurrency control, persistence, retry wakeups and approval decisions. State is JSON serializable. Synchronize changes to each task externally. A successful end node terminates the task.

The current model includes worker names and job IDs used by the scenario orchestrator. These fields are part of the initial API and do not require Task Bus. UUID generation uses github.com/google/uuid.
