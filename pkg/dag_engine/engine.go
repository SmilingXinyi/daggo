package dag_engine

import (
	"time"

	"github.com/google/uuid"
	"github.com/SmilingXinyi/daggo/pkg/scenario"
)

type State struct {
	Status     string          `json:"status"`
	Result     *string         `json:"result"`
	Output     scenario.Values `json:"output,omitempty"`
	Error      string          `json:"error,omitempty"`
	FinishedAt *time.Time      `json:"finishedAt,omitempty"`
}

type Task struct {
	State
	ID         string           `json:"taskId"`
	ScenarioID string           `json:"scenarioId"`
	Version    int              `json:"version"`
	Actor      string           `json:"actor"`
	Input      scenario.Values  `json:"input"`
	CreatedAt  time.Time        `json:"createdAt"`
	Nodes      map[string]*Node `json:"nodes"`
}

type Node struct {
	State
	ID        string          `json:"taskNodeId"`
	Input     scenario.Values `json:"input"`
	Winner    string          `json:"winner,omitempty"`
	Selected  map[string]bool `json:"selected,omitempty"`
	Execution int             `json:"execution"`
	JobID     string          `json:"jobId,omitempty"`
	Due       *time.Time      `json:"due,omitempty"`
	Decision  string          `json:"decision,omitempty"`
}

func (state *State) Finish(result, reason string, now time.Time) {
	state.Status = "finished"
	state.Result = &result
	state.Error = reason
	state.FinishedAt = &now
}

func (node *Node) Queue() {
	node.Execution++
	node.JobID = uuid.NewString()
	node.Status = "queued"
	node.Due = nil
	node.Error = ""
}

// Stop leaves active deliveries open until Redis confirms cancellation or completion.
func (task *Task) Stop(result, reason string, now time.Time) {
	if task.Result != nil {
		return
	}
	task.Finish(result, reason, now)
	for _, node := range task.Nodes {
		switch node.Status {
		case "pending", "waiting_approval", "waiting_retry":
			node.Due = nil
			node.Finish("cancelled", reason, now)
		}
	}
}

func (task *Task) Complete(spec scenario.Node, version scenario.Version, result string, output scenario.Values, reason string, known bool, now time.Time) {
	node := task.Nodes[spec.ID]
	if node.Result != nil {
		return
	}
	if result == "success" {
		checked, err := version.Types[spec.NodeTypeID].Outputs.Apply(output, false)
		if err != nil {
			result = "failure"
			reason = err.Error()
			known = false
		} else {
			node.Output = checked
		}
	}
	if known && result == "failure" && task.Result == nil && node.Execution <= spec.Retry.Max {
		due := now.Add(time.Duration(spec.Retry.IntervalMS) * time.Millisecond)
		node.Status = "waiting_retry"
		node.Error = reason
		node.Due = &due
	} else {
		node.Finish(result, reason, now)
	}
	task.Advance(version, now)
}

// Advance evaluates local nodes until only external work remains.
func (task *Task) Advance(version scenario.Version, now time.Time) {
	if task.Result != nil {
		return
	}
	if task.Nodes == nil {
		task.Nodes = map[string]*Node{}
	}
	incoming := map[string][]scenario.Edge{}
	for _, edge := range version.Edges {
		incoming[edge.To] = append(incoming[edge.To], edge)
	}
	for _, spec := range version.Nodes {
		if task.Nodes[spec.ID] == nil {
			task.Nodes[spec.ID] = &Node{ID: uuid.NewString(), State: State{Status: "pending"}}
		}
	}
	for changed := true; changed; {
		changed = false
		for _, spec := range version.Nodes {
			node := task.Nodes[spec.ID]
			if node.Status != "pending" {
				continue
			}
			action, winner := task.join(spec.Join, incoming[spec.ID])
			if action == "wait" {
				continue
			}
			changed = true
			if action != "ready" {
				node.Finish(action, "", now)
				continue
			}
			node.Winner = winner
			input, err := task.mapInput(spec, winner, version)
			if err != nil {
				node.Finish("failure", err.Error(), now)
				continue
			}
			node.Input = input
			switch spec.Kind {
			case "start":
				node.Output = task.Input
				node.Finish("success", "", now)
			case "condition":
				selected, err := task.selectBranches(spec)
				if err != nil {
					node.Finish("failure", err.Error(), now)
				} else {
					node.Selected = selected
					node.Finish("success", "", now)
				}
			case "business":
				if spec.Manual {
					node.Status = "waiting_approval"
				} else {
					node.Queue()
				}
			case "end":
				node.Output = input
				node.Finish("success", "", now)
				task.Output = input
				task.Stop("success", "", now)
				return
			}
		}
	}
	waiting := false
	for _, node := range task.Nodes {
		switch node.Status {
		case "queued", "running", "waiting_retry":
			task.Status = "running"
			return
		case "waiting_approval":
			waiting = true
		}
	}
	if waiting {
		task.Status = "waiting"
		return
	}
	task.Stop("failure", "end_unreachable", now)
}

// Unselected edges are neutral. A failed required dependency blocks an all join.
func (task *Task) join(mode string, edges []scenario.Edge) (string, string) {
	if len(edges) == 0 {
		return "ready", ""
	}
	pending, failed, success := false, false, false
	for _, edge := range edges {
		source := task.Nodes[edge.From]
		if source.Result == nil {
			pending = true
			continue
		}
		switch *source.Result {
		case "skipped":
			continue
		case "success":
			if edge.Branch != "" && !source.Selected[edge.Branch] {
				continue
			}
			if mode == "any" {
				return "ready", edge.From
			}
			success = true
		default:
			failed = true
		}
	}
	if failed && mode != "any" {
		return "blocked", ""
	}
	if pending {
		return "wait", ""
	}
	if failed {
		return "blocked", ""
	}
	if success {
		return "ready", ""
	}
	return "skipped", ""
}
