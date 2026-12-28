package dag_engine

import (
	"math/rand/v2"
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
		Types: map[string]scenario.NodeType{"echo": {ID: "echo", Worker: "echo", Name: "echo", Inputs: scenario.Fields{"text": {Type: "string"}}, Outputs: scenario.Fields{"text": {Type: "string"}, "content": {Type: "string"}}}}}
}

func TestWinner(test *testing.T) {
	version := fixture()
	if err := version.Validate(); err != nil {
		test.Fatal(err)
	}
	now := time.Now()
	for range 100 {
		task := Task{}
		task.Advance(version, now)
		first := 1 + rand.IntN(2)
		last := 3 - first
		for _, index := range []int{first, last} {
			spec := version.Nodes[index]
			task.Complete(spec, version, "success", scenario.Values{"text": spec.ID, "content": spec.ID}, "", true, now)
		}
		join := task.Nodes["join"]
		if task.Status != "waiting" || join.Input["text"] != version.Nodes[first].ID || join.Winner != version.Nodes[first].ID {
			test.Fatal(join)
		}
		join.Queue()
		task.Complete(version.Nodes[3], version, "success", nil, "", true, now)
		task.Stop("cancelled", "late", now)
		if *task.Result != "success" || join.Execution != 1 {
			test.Fatal(task)
		}
	}
}

func TestJoins(test *testing.T) {
	for _, mode := range []string{"any", "all"} {
		version := fixture()
		version.Nodes[3].Join = mode
		now := time.Now()
		task := Task{}
		task.Advance(version, now)
		task.Complete(version.Nodes[1], version, "failure", nil, "failed", true, now)
		if task.Result != nil {
			test.Fatal("active branch was closed")
		}
		task.Complete(version.Nodes[2], version, "success", nil, "", true, now)
		if mode == "all" && (*task.Result != "failure" || *task.Nodes["join"].Result != "blocked") || mode == "any" && task.Status != "waiting" {
			test.Fatal(task)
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
				task := Task{}
				task.Advance(version, time.Now())
				if value < 0 && fallback == "" {
					if *task.Result != "failure" || *task.Nodes["end"].Result != "skipped" {
						test.Fatal(task)
					}
					continue
				}
				if (task.Nodes["a"].Status == "queued") != (value > 0) || (task.Nodes["b"].Status == "queued") != (value < 0 || mode == "multiple") {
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
