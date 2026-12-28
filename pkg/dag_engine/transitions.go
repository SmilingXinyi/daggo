package dag_engine

import (
	"errors"
	"slices"
	"time"

	"github.com/SmilingXinyi/daggo/pkg/scenario"
	"github.com/google/uuid"
)

const (
	Success   = "success"
	Failure   = "failure"
	Cancelled = "cancelled"
)

var (
	ErrStaleExecution    = errors.New("execution is unknown or no longer active")
	ErrInvalidTransition = errors.New("invalid transition")
	ErrRetryNotDue       = errors.New("retry is not due")
)

// Outcome describes a single invocation. Permanent suppresses automatic retries,
// including when an external effect may have happened but its result was lost.
type Outcome struct {
	Result    string
	Output    scenario.Values
	Error     string
	Permanent bool
}

func (node *NodeState) prepare() {
	node.Execution++
	node.ExecutionID = uuid.NewString()
	node.Status = "ready"
	node.Due = nil
	node.Error = ""
}

func (run *Run) active(id string) (string, *NodeState, error) {
	if id != "" {
		for key, node := range run.state.Nodes {
			if node.ExecutionID == id && (node.Status == "ready" || node.Status == "running") {
				return key, node, nil
			}
		}
	}
	return "", nil, ErrStaleExecution
}

// Begin removes an invocation from Ready and lets it finish after cancellation.
// Synchronous callers may complete a ready invocation directly.
func (run *Run) Begin(executionID string) error {
	_, node, err := run.active(executionID)
	if err != nil {
		return err
	}
	if node.Status != "ready" {
		return ErrInvalidTransition
	}
	node.Status = "running"
	return nil
}

// Complete applies a result once. A late result can settle a running node
// after termination, but cannot start further work or change the final result.
func (run *Run) Complete(executionID string, outcome Outcome, now time.Time) error {
	id, node, err := run.active(executionID)
	if err != nil {
		return err
	}
	spec := run.engine.nodes[id]
	switch outcome.Result {
	case Success:
		output, err := run.engine.version.Types[spec.NodeTypeID].Outputs.Apply(outcome.Output, false)
		if err == nil {
			output, err = copyJSON(output)
		}
		if err != nil {
			outcome = Outcome{Result: Failure, Error: err.Error(), Permanent: true}
		} else {
			node.Output = output
			outcome.Error = ""
		}
	case Failure, Cancelled:
	default:
		return ErrInvalidTransition
	}
	if outcome.Result == Failure && !outcome.Permanent && run.state.Result == nil && node.Execution <= spec.Retry.Max {
		due := now.Add(time.Duration(spec.Retry.IntervalMS) * time.Millisecond)
		node.Status = "waiting_retry"
		node.Error = outcome.Error
		node.Due = &due
		return nil
	}
	node.finish(outcome.Result, outcome.Error, now)
	if run.state.Result == nil {
		// The work list can grow during evaluation. Keep the shared index immutable.
		run.advance(slices.Clone(run.engine.outgoing[id]), now)
	}
	return nil
}

// Retry releases a due retry. The previous execution ID guards delayed timers.
func (run *Run) Retry(previousID string, now time.Time) error {
	for _, node := range run.state.Nodes {
		if previousID != "" && node.ExecutionID == previousID && node.Status == "waiting_retry" {
			if now.Before(*node.Due) {
				return ErrRetryNotDue
			}
			node.prepare()
			return nil
		}
	}
	return ErrStaleExecution
}

func (run *Run) Approve(nodeID string) error {
	node := run.state.Nodes[nodeID]
	if node == nil || node.Status != "waiting_approval" {
		return ErrInvalidTransition
	}
	node.Decision = "approve"
	node.prepare()
	run.state.Status = "running"
	return nil
}

func (run *Run) Reject(nodeID string, reason string, now time.Time) error {
	node := run.state.Nodes[nodeID]
	if node == nil || node.Status != "waiting_approval" {
		return ErrInvalidTransition
	}
	node.Decision = "reject"
	run.stop(Cancelled, reason, now)
	return nil
}

func (run *Run) Cancel(reason string, now time.Time) {
	run.stop(Cancelled, reason, now)
}

func (run *Run) stop(result, reason string, now time.Time) {
	if run.state.Result != nil {
		return
	}
	run.state.finish(result, reason, now)
	for _, node := range run.state.Nodes {
		switch node.Status {
		case "pending", "ready", "waiting_approval", "waiting_retry":
			node.Due = nil
			node.finish(Cancelled, reason, now)
		}
	}
}

func (state *State) finish(result, reason string, now time.Time) {
	state.Status = "finished"
	state.Result = &result
	state.Error = reason
	state.FinishedAt = &now
}
