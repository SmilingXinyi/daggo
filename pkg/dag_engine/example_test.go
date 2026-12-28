package dag_engine_test

import (
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/SmilingXinyi/daggo/pkg/dag_engine"
	"github.com/SmilingXinyi/daggo/pkg/scenario"
)

func ExampleEngine_Start() {
	data, err := os.ReadFile("../../examples/approval.json")
	if err != nil {
		panic(err)
	}
	var graph scenario.Version
	if err := json.Unmarshal(data, &graph); err != nil {
		panic(err)
	}
	engine, err := dag_engine.New(graph)
	if err != nil {
		panic(err)
	}
	run, err := engine.Start(scenario.Values{"text": "Hello"}, time.Now())
	if err != nil {
		panic(err)
	}
	fmt.Println(run.Snapshot().Status)
	if err := run.Approve("echo"); err != nil {
		panic(err)
	}
	action := run.Ready()[0]
	fmt.Println(action.NodeID, action.Input["text"])
	outcome := dag_engine.Outcome{Result: dag_engine.Success, Output: scenario.Values{"language": "en"}}
	if err := run.Complete(action.ID, outcome, time.Now()); err != nil {
		panic(err)
	}
	fmt.Println(run.Snapshot().Output["language"])
	// Output:
	// waiting
	// echo Hello
	// en
}
