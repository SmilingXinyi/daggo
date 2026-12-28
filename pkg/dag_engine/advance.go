package dag_engine

import (
	"time"

	"github.com/SmilingXinyi/daggo/pkg/scenario"
)

// Only visit successors whose dependencies may have changed. Local transitions
// are evaluated synchronously, before returning control to the caller.
func (run *Run) advance(pending []string, now time.Time) {
	state := &run.state
	graph := run.engine
	for len(pending) > 0 {
		id := pending[0]
		pending = pending[1:]
		node := state.Nodes[id]
		if node.Status != "pending" {
			continue
		}
		spec := graph.nodes[id]
		action, winner := state.join(spec.Join, graph.incoming[id])
		if action == "wait" {
			continue
		}
		if action == "ready" {
			node.Winner = winner
			run.activate(spec, node, now)
			if state.Result != nil {
				return
			}
		} else {
			node.finish(action, "", now)
		}
		if node.Result != nil {
			pending = append(pending, graph.outgoing[id]...)
		}
	}
	run.updateStatus(now)
}

func (run *Run) activate(spec scenario.Node, node *NodeState, now time.Time) {
	state := &run.state
	input, err := state.mapInput(spec, node.Winner, run.engine.version)
	if err != nil {
		node.finish(Failure, err.Error(), now)
		return
	}
	node.Input = input
	switch spec.Kind {
	case "start":
		node.Output = state.Input
		node.finish(Success, "", now)
	case "condition":
		selected, err := state.selectBranches(spec)
		if err != nil {
			node.finish(Failure, err.Error(), now)
			return
		}
		node.Selected = selected
		node.finish(Success, "", now)
	case "business":
		if spec.Manual {
			node.Status = "waiting_approval"
		} else {
			node.prepare()
		}
	case "end":
		node.Output = input
		node.finish(Success, "", now)
		state.Output = input
		run.stop(Success, "", now)
	}
}

func (run *Run) updateStatus(now time.Time) {
	waiting := false
	for _, node := range run.state.Nodes {
		switch node.Status {
		case "ready", "running", "waiting_retry":
			run.state.Status = "running"
			return
		case "waiting_approval":
			waiting = true
		}
	}
	if waiting {
		run.state.Status = "waiting"
		return
	}
	run.stop(Failure, "end_unreachable", now)
}

// Unselected edges are neutral. A failed required dependency blocks an all join.
func (state *Snapshot) join(mode string, edges []scenario.Edge) (string, string) {
	if len(edges) == 0 {
		return "ready", ""
	}
	pending, failed, success := false, false, false
	for _, edge := range edges {
		source := state.Nodes[edge.From]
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
