# daggo

A lightweight, embeddable DAG execution engine for Go.

Define a graph, ask which nodes are ready, and return their results. Go functions,
HTTP calls and asynchronous executors all use the same interface. The engine runs
in the caller's goroutine. Its only external dependency is `github.com/google/uuid`.

## Try it

With Go 1.25 or later, run the [local function example](examples/local/main.go)
from this repository.

```sh
go run ./examples/local
# HELLO DAGGO
```

To add the library to another module, run
`go get github.com/SmilingXinyi/daggo@v0.2.0`. Import the graph model from
`github.com/SmilingXinyi/daggo/pkg/scenario` and the engine from
`github.com/SmilingXinyi/daggo/pkg/dag_engine`.

A graph can come from Go code or JSON. [approval.json](examples/approval.json)
and [condition.json](examples/condition.json) are complete `scenario.Version`
documents. [This executable example](pkg/dag_engine/example_test.go) reads a
graph, approves a node, supplies its output, and reads the final result.

## Run a graph

```go
engine, err := dag_engine.New(graph)
if err != nil {
    return err
}
run, err := engine.Start(input, time.Now())
if err != nil {
    return err
}
for {
    ready := run.Ready()
    if len(ready) == 0 {
        break
    }
    action := ready[0]
    outcome := execute(action.NodeTypeID, action.Input) // provided by the host
    if err := run.Complete(action.ID, outcome, time.Now()); err != nil {
        return err
    }
}
state := run.Snapshot()
```

- `New` validates and indexes the definition. Share the engine across runs.
  Serialize changes to each individual run.
- `Ready` lists detached inputs in declaration order. For asynchronous work,
  call `Begin(action.ID)` before handing off. Readiness may change after every
  result, especially when the end node uses an `any` join.
- `Complete` accepts an execution ID and an `Outcome` with result `Success`,
  `Failure` or `Cancelled`. Duplicate or superseded IDs return
  `ErrStaleExecution`. A successful result with invalid output fails that node.
- An empty ready list may mean the run is waiting. Check `state.Result` for
  termination. Inspect `state.Nodes` for ongoing work, approvals and retry times.
- `Approve(nodeID)` releases the original input. `Reject(nodeID, reason, now)`
  cancels the run. On cancellation or reaching the end, invocations already
  started with `Begin` can report their results without advancing the graph.
- On a retryable failure, the host schedules `Retry(previousID, now)` at
  `node.Due`. A retry gets a fresh ID. Set `Outcome.Permanent` to prevent retries
  for an uncertain or final failure. The engine starts no timers.
- Save the JSON representation of `run.Snapshot()` with its graph. Use
  `engine.Restore(snapshot)` for trusted checkpoints of that graph. Restore
  preserves in-flight IDs. The host handles external effects and deduplication.
  Use JSON-compatible values. Numbers decoded into interface values use float64.

## Graph semantics

Graphs have one start, one end, and up to 512 nodes and 4096 edges. The end's
mapped input becomes the run output. Business nodes reference input and output
contracts by `nodeTypeId`. An `all` join waits for every selected dependency,
and an `any` join takes the first success with its own candidate mapping.
Condition nodes support ordered single selection or multiple matches, a default
branch, and one level of AND or OR. Skipped paths propagate. When no work
remains and the end was never reached, the run fails with `end_unreachable`.

## Migrating from v0.1

Version 0.2 changes the Go API. Replace direct mutation of `Task` and `Node`
with `Engine.Start`, `Run` methods and snapshots. Keep display names, routing,
revision numbers and user identities in your application. Node types contain
only the ID and field contracts. Translate older application records into
snapshots using their published graph and existing invocation identities.
