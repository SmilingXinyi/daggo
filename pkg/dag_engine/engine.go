// Package dag_engine evaluates DAGs in memory. The host owns execution,
// storage, scheduling and synchronization of each run.
package dag_engine

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"time"

	"github.com/SmilingXinyi/daggo/pkg/scenario"
)

// Engine is an immutable graph. It can be shared across independent runs.
type Engine struct {
	version  scenario.Version
	key      string
	start    string
	nodes    map[string]scenario.Node
	incoming map[string][]scenario.Edge
	outgoing map[string][]string
}

// New validates and indexes a private copy of the JSON definition.
func New(version scenario.Version) (*Engine, error) {
	if err := version.Validate(); err != nil {
		return nil, err
	}
	data, err := json.Marshal(version)
	if err != nil {
		return nil, err
	}
	graph := &Engine{
		key:      fmt.Sprintf("%x", sha256.Sum256(data)),
		nodes:    make(map[string]scenario.Node),
		incoming: make(map[string][]scenario.Edge),
		outgoing: make(map[string][]string),
	}
	if err := json.Unmarshal(data, &graph.version); err != nil {
		return nil, err
	}
	for _, node := range graph.version.Nodes {
		graph.nodes[node.ID] = node
		if node.Kind == "start" {
			graph.start = node.ID
		}
	}
	for _, edge := range graph.version.Edges {
		graph.incoming[edge.To] = append(graph.incoming[edge.To], edge)
		graph.outgoing[edge.From] = append(graph.outgoing[edge.From], edge.To)
	}
	return graph, nil
}

// Run belongs to one caller. Serialize transitions for the same run.
type Run struct {
	engine *Engine
	state  Snapshot
}

// Start evaluates local nodes until the graph needs external input or finishes.
func (graph *Engine) Start(input scenario.Values, now time.Time) (*Run, error) {
	values, err := graph.version.Inputs.Apply(input, true)
	if err != nil {
		return nil, err
	}
	values, err = copyJSON(values)
	if err != nil {
		return nil, err
	}
	state := Snapshot{GraphID: graph.key, Input: values, Nodes: make(map[string]*NodeState)}
	for id := range graph.nodes {
		node := &NodeState{}
		node.Status = "pending"
		state.Nodes[id] = node
	}
	run := &Run{engine: graph, state: state}
	run.advance([]string{graph.start}, now)
	return run, nil
}

// Execution is one invocation. A retry gets a new ID and the same node ID.
type Execution struct {
	ID         string
	NodeID     string
	NodeTypeID string
	Number     int
	Input      scenario.Values
}

// Ready returns detached inputs in declaration order. Reading does not claim work.
func (run *Run) Ready() []Execution {
	var ready []Execution
	for _, spec := range run.engine.version.Nodes {
		node := run.state.Nodes[spec.ID]
		if node.Status == "ready" {
			ready = append(ready, Execution{
				ID: node.ExecutionID, NodeID: spec.ID, NodeTypeID: spec.NodeTypeID,
				Number: node.Execution, Input: cloneValues(node.Input),
			})
		}
	}
	return ready
}
