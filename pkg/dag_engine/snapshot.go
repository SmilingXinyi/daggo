package dag_engine

import (
	"encoding/json"
	"fmt"
	"maps"
	"time"

	"github.com/SmilingXinyi/daggo/pkg/scenario"
)

type State struct {
	Status     string          `json:"status"`
	Result     *string         `json:"result"`
	Output     scenario.Values `json:"output,omitempty"`
	Error      string          `json:"error,omitempty"`
	FinishedAt *time.Time      `json:"finishedAt,omitempty"`
}

type Snapshot struct {
	State
	GraphID string                `json:"graphId"`
	Input   scenario.Values       `json:"input"`
	Nodes   map[string]*NodeState `json:"nodes"`
}

// Progress is the state of a node across all its invocations.
type Progress struct {
	State
	Input     scenario.Values `json:"input"`
	Winner    string          `json:"winner,omitempty"`
	Selected  map[string]bool `json:"selected,omitempty"`
	Execution int             `json:"execution"`
	Due       *time.Time      `json:"due,omitempty"`
	Decision  string          `json:"decision,omitempty"`
}

type NodeState struct {
	Progress
	ExecutionID string `json:"executionId,omitempty"`
}

func copyJSON[Value any](source Value) (Value, error) {
	var target Value
	data, err := json.Marshal(source)
	if err != nil {
		return target, err
	}
	err = json.Unmarshal(data, &target)
	return target, err
}

// Values are normalized to JSON on entry. Copy nested containers so callers
// can mutate inputs and checkpoints without changing the live run.
func cloneValue(value any) any {
	switch item := value.(type) {
	case scenario.Values:
		return cloneValues(item)
	case []any:
		copy := make([]any, len(item))
		for index, element := range item {
			copy[index] = cloneValue(element)
		}
		return copy
	default:
		return item
	}
}

func cloneValues(values scenario.Values) scenario.Values {
	if values == nil {
		return nil
	}
	result := make(scenario.Values, len(values))
	for key, value := range values {
		result[key] = cloneValue(value)
	}
	return result
}

func clonePointer[Value any](source *Value) *Value {
	if source == nil {
		return nil
	}
	value := *source
	return &value
}

func (state State) clone() State {
	state.Output = cloneValues(state.Output)
	state.Result = clonePointer(state.Result)
	state.FinishedAt = clonePointer(state.FinishedAt)
	return state
}

// Snapshot returns a detached, JSON-serializable checkpoint.
func (run *Run) Snapshot() Snapshot {
	snapshot := run.state
	snapshot.State = snapshot.State.clone()
	snapshot.Input = cloneValues(snapshot.Input)
	snapshot.Nodes = make(map[string]*NodeState, len(run.state.Nodes))
	for id, node := range run.state.Nodes {
		detached := *node
		detached.State = node.State.clone()
		detached.Input = cloneValues(node.Input)
		detached.Due = clonePointer(node.Due)
		detached.Selected = maps.Clone(node.Selected)
		snapshot.Nodes[id] = &detached
	}
	return snapshot
}

// GraphID identifies the definition used by a checkpoint.
func (graph *Engine) GraphID() string { return graph.key }

// Restore resumes trusted persisted state without evaluating nodes again.
func (graph *Engine) Restore(snapshot Snapshot) (*Run, error) {
	if snapshot.GraphID != graph.key || len(snapshot.Nodes) != len(graph.nodes) {
		return nil, fmt.Errorf("snapshot belongs to another graph")
	}
	switch snapshot.Status {
	case "running", "waiting", "finished":
	default:
		return nil, fmt.Errorf("unknown run status %q", snapshot.Status)
	}
	if (snapshot.Status == "finished") != (snapshot.Result != nil) {
		return nil, fmt.Errorf("inconsistent run result")
	}
	seen := map[string]bool{}
	for id, spec := range graph.nodes {
		node := snapshot.Nodes[id]
		if node == nil || (node.Status == "finished") != (node.Result != nil) || (node.Status == "waiting_retry") != (node.Due != nil) {
			return nil, fmt.Errorf("invalid node state %q", id)
		}
		if node.ExecutionID != "" {
			if seen[node.ExecutionID] || spec.Kind != "business" || node.Execution < 1 {
				return nil, fmt.Errorf("invalid execution for %q", id)
			}
			seen[node.ExecutionID] = true
		}
		if snapshot.Result != nil && node.Status != "running" && node.Status != "finished" {
			return nil, fmt.Errorf("unexpected work after termination at %q", id)
		}
		switch node.Status {
		case "pending", "finished":
		case "waiting_approval":
			if !spec.Manual {
				return nil, fmt.Errorf("unexpected approval at %q", id)
			}
		case "ready", "running", "waiting_retry":
			if node.ExecutionID == "" {
				return nil, fmt.Errorf("missing execution for %q", id)
			}
		default:
			return nil, fmt.Errorf("unknown status at %q", id)
		}
	}
	state, err := copyJSON(snapshot)
	if err != nil {
		return nil, err
	}
	return &Run{engine: graph, state: state}, nil
}
