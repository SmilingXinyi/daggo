// The host invokes a local Go function for each ready node.
package main

import (
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/SmilingXinyi/daggo/pkg/dag_engine"
	"github.com/SmilingXinyi/daggo/pkg/scenario"
)

func main() {
	text := scenario.Fields{"text": {Type: "string", Required: true}}
	engine, err := dag_engine.New(scenario.Version{
		Definition: scenario.Definition{
			SchemaVersion: 1,
			Inputs:        text,
			Nodes: []scenario.Node{
				{ID: "start", Kind: "start"},
				{ID: "format", Kind: "business", NodeTypeID: "uppercase", Input: scenario.Mapping{
					"text": {Source: "task", Field: "text"},
				}},
				{ID: "end", Kind: "end", Input: scenario.Mapping{
					"text": {Source: "output", Node: "format", Field: "text"},
				}},
			},
			Edges: []scenario.Edge{{From: "start", To: "format"}, {From: "format", To: "end"}},
		},
		Types: map[string]scenario.NodeType{
			"uppercase": {ID: "uppercase", Inputs: text, Outputs: text},
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	run, err := engine.Start(scenario.Values{"text": "hello daggo"}, time.Now())
	if err != nil {
		log.Fatal(err)
	}
	for {
		ready := run.Ready()
		if len(ready) == 0 {
			break
		}
		execution := ready[0]
		output := scenario.Values{"text": strings.ToUpper(execution.Input["text"].(string))}
		err = run.Complete(execution.ID, dag_engine.Outcome{Result: dag_engine.Success, Output: output}, time.Now())
		if err != nil {
			log.Fatal(err)
		}
	}
	result := run.Snapshot()
	if result.Result == nil || *result.Result != dag_engine.Success {
		log.Fatal(result.Status, result.Error)
	}
	fmt.Println(result.Output["text"])
}
