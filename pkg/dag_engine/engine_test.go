package dag_engine

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/SmilingXinyi/daggo/pkg/scenario"
)

func fixture() scenario.Version {
	return scenario.Version{Definition: scenario.Definition{SchemaVersion: 1, Nodes: []scenario.Node{
		{ID: "start", Kind: "start"}, {ID: "a", Kind: "business", NodeTypeID: "echo"}, {ID: "b", Kind: "business", NodeTypeID: "echo"},
		{ID: "join", Kind: "business", Manual: true, NodeTypeID: "echo", Join: "any", Candidates: map[string]scenario.Mapping{
			"a": {"text": {Source: "output", Node: "a", Field: "text"}}, "b": {"text": {Source: "output", Node: "b", Field: "content"}}}},
		{ID: "end", Kind: "end"}}, Edges: []scenario.Edge{{From: "start", To: "a"}, {From: "start", To: "b"}, {From: "a", To: "join"}, {From: "b", To: "join"}, {From: "join", To: "end"}}},
		Types: map[string]scenario.NodeType{"echo": {ID: "echo", Inputs: scenario.Fields{"text": {Type: "string"}}, Outputs: scenario.Fields{"text": {Type: "string"}, "content": {Type: "string"}}}}}
}

func startRun(test *testing.T, version scenario.Version) (*Engine, *Run) {
	test.Helper()
	engine, err := New(version)
	if err != nil {
		test.Fatal(err)
	}
	run, err := engine.Start(nil, time.Now())
	if err != nil {
		test.Fatal(err)
	}
	return engine, run
}

func check(test *testing.T, err error) {
	test.Helper()
	if err != nil {
		test.Fatal(err)
	}
}

func TestWinner(test *testing.T) {
	for _, first := range []int{0, 1} {
		version := fixture()
		_, run := startRun(test, version)
		now := time.Now()
		work := run.Ready()
		for _, item := range []Execution{work[first], work[1-first]} {
			check(test, run.Complete(item.ID, Outcome{Result: Success, Output: scenario.Values{"text": item.NodeID, "content": item.NodeID}}, now))
		}
		state := run.Snapshot()
		join := state.Nodes["join"]
		if state.Status != "waiting" || join.Input["text"] != work[first].NodeID || join.Winner != work[first].NodeID || len(run.Ready()) != 0 {
			test.Fatal(join)
		}
		check(test, run.Approve("join"))
		check(test, run.Complete(run.Ready()[0].ID, Outcome{Result: Success}, now))
		run.Cancel("late", now)
		state = run.Snapshot()
		if *state.Result != Success || state.Nodes["join"].Execution != 1 {
			test.Fatal(state)
		}
	}
}

func TestJoins(test *testing.T) {
	for _, mode := range []string{"any", "all"} {
		version := fixture()
		version.Nodes[3].Join = mode
		version.Nodes[3].Candidates = nil
		_, run := startRun(test, version)
		work := run.Ready()
		now := time.Now()
		check(test, run.Complete(work[0].ID, Outcome{Result: Failure}, now))
		if run.Snapshot().Result != nil {
			test.Fatal("active branch was closed")
		}
		check(test, run.Complete(work[1].ID, Outcome{Result: Success}, now))
		state := run.Snapshot()
		if mode == "all" && (*state.Result != Failure || *state.Nodes["join"].Result != "blocked") || mode == "any" && state.Status != "waiting" {
			test.Fatal(state)
		}
	}
}

func TestCondition(test *testing.T) {
	for _, mode := range []string{"single", "multiple"} {
		for _, fallback := range []string{"", "other"} {
			for _, value := range []float64{-1, 1} {
				version := fixture()
				compare := scenario.Comparison{Left: scenario.Reference{Source: "literal", Value: value}, Right: scenario.Reference{Source: "literal", Value: float64(0)}, Op: "gt"}
				condition := scenario.Node{ID: "choose", Kind: "condition", Selection: mode, Default: fallback, Branches: []scenario.Branch{{ID: "one", Logic: "AND", Tests: []scenario.Comparison{compare, compare}}, {ID: "two", Logic: "OR", Tests: []scenario.Comparison{compare, compare}}}}
				version.Nodes = append(version.Nodes, condition)
				version.Edges[0] = scenario.Edge{From: "choose", To: "a", Branch: "one"}
				version.Edges[1] = scenario.Edge{From: "choose", To: "b", Branch: "two"}
				version.Edges = append(version.Edges, scenario.Edge{From: "start", To: "choose"})
				if fallback != "" {
					version.Edges = append(version.Edges, scenario.Edge{From: "choose", To: "b", Branch: fallback})
				}
				if err := version.Validate(); err != nil {
					test.Fatal(err)
				}
				_, run := startRun(test, version)
				task := run.Snapshot()
				if value < 0 && fallback == "" {
					if *task.Result != "failure" || *task.Nodes["end"].Result != "skipped" {
						test.Fatal(task)
					}
					continue
				}
				if (task.Nodes["a"].Status == "ready") != (value > 0) || (task.Nodes["b"].Status == "ready") != (value < 0 || mode == "multiple") {
					test.Fatal(task)
				}
			}
		}
	}
}

func TestPublishErrors(test *testing.T) {
	for _, change := range []func(*scenario.Version){
		func(version *scenario.Version) {
			version.Edges = append(version.Edges, scenario.Edge{From: "join", To: "a"})
		},
		func(version *scenario.Version) {
			version.Nodes[3].Candidates["a"]["text"] = scenario.Reference{Source: "output", Node: "b", Field: "text"}
		},
		func(version *scenario.Version) { version.Edges = version.Edges[:4] },
		func(version *scenario.Version) { version.Nodes[1].Retry.Max = -1 },
	} {
		version := fixture()
		change(&version)
		if version.Validate() == nil {
			test.Fatal("invalid graph published")
		}
	}
}

func TestRestoreRetryAndLateResult(test *testing.T) {
	version := fixture()
	version.Nodes[1].Retry = scenario.Retry{Max: 1, IntervalMS: 200}
	engine, run := startRun(test, version)
	first := run.Ready()[0]
	now := time.Now().UTC()
	check(test, run.Complete(first.ID, Outcome{Result: Failure}, now))
	data, err := json.Marshal(run.Snapshot())
	check(test, err)
	var restored Snapshot
	check(test, json.Unmarshal(data, &restored))
	run, err = engine.Restore(restored)
	check(test, err)
	restored.Nodes["a"].Due = nil
	if !errors.Is(run.Retry(first.ID, now), ErrRetryNotDue) {
		test.Fatal("early retry")
	}
	check(test, run.Retry(first.ID, now.Add(200*time.Millisecond)))
	retry := run.Ready()[0]
	if retry.ID == first.ID || retry.Number != 2 {
		test.Fatal(retry)
	}
	if !errors.Is(run.Complete(first.ID, Outcome{Result: Success}, now), ErrStaleExecution) {
		test.Fatal("stale execution")
	}
	check(test, run.Complete(retry.ID, Outcome{Result: Success}, now))
	if !errors.Is(run.Complete(retry.ID, Outcome{Result: Failure}, now), ErrStaleExecution) {
		test.Fatal("duplicate completion")
	}
	version.Nodes[1].Retry.Max = 2
	other, err := New(version)
	check(test, err)
	if _, err = other.Restore(run.Snapshot()); err == nil {
		test.Fatal("changed graph")
	}
}

func TestStopAndDrain(test *testing.T) {
	for _, reject := range []bool{true, false} {
		version := fixture()
		version.Nodes[1].Retry.Max = 2
		_, run := startRun(test, version)
		now := time.Now()
		work := run.Ready()
		check(test, run.Begin(work[0].ID))
		if reject {
			check(test, run.Complete(work[1].ID, Outcome{Result: Success}, now))
			check(test, run.Reject("join", "declined", now))
		} else {
			run.Cancel("stop", now)
			if !errors.Is(run.Begin(work[1].ID), ErrStaleExecution) {
				test.Fatal("started cancelled work")
			}
		}
		check(test, run.Complete(work[0].ID, Outcome{Result: Failure}, now))
		state := run.Snapshot()
		if *state.Result != Cancelled || *state.Nodes["a"].Result != Failure || len(run.Ready()) != 0 {
			test.Fatal(state)
		}
	}
}

func TestDetachedInputsAndPermanentFailure(test *testing.T) {
	version := fixture()
	version.Nodes[1].Retry.Max = 3
	version.Types["echo"].Inputs["data"] = scenario.Field{Type: "object", Default: scenario.Values{"key": "value"}}
	_, run := startRun(test, version)
	first := run.Ready()[0]
	first.Input["data"].(map[string]any)["key"] = "changed"
	if run.Ready()[0].Input["data"].(map[string]any)["key"] != "value" {
		test.Fatal("input mutation leaked")
	}
	check(test, run.Complete(first.ID, Outcome{Result: Failure, Permanent: true}, time.Now()))
	if run.Snapshot().Nodes["a"].Status != "finished" {
		test.Fatal("permanent failure retried")
	}
}

func TestEngineCanBeShared(test *testing.T) {
	version := fixture()
	engine, err := New(version)
	check(test, err)
	version.Nodes[1].Manual = true
	for range 12 {
		test.Run("isolated", func(test *testing.T) {
			test.Parallel()
			run, err := engine.Start(nil, time.Now())
			check(test, err)
			work := run.Ready()
			if len(work) != 2 {
				test.Fatal(work)
			}
			check(test, run.Complete(work[0].ID, Outcome{Result: Success}, time.Now()))
			check(test, run.Approve("join"))
			for _, action := range run.Ready() {
				if action.NodeID == "join" {
					check(test, run.Complete(action.ID, Outcome{Result: Success}, time.Now()))
				}
			}
			state := run.Snapshot()
			if *state.Result != Success || *state.Nodes["b"].Result != Cancelled {
				test.Fatal(state)
			}
		})
	}
}
