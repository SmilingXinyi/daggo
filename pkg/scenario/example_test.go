package scenario

import (
	"encoding/json"
	"os"
	"testing"
)

func TestExampleDrafts(test *testing.T) {
	for _, name := range []string{"draft", "condition"} {
		data, err := os.ReadFile("../../examples/" + name + ".json")
		if err != nil {
			test.Fatal(err)
		}
		var body struct{ Definition Definition }
		if err = json.Unmarshal(data, &body); err != nil {
			test.Fatal(err)
		}
		field := Field{Type: "string", Required: true}
		version := Version{Definition: body.Definition, Types: map[string]NodeType{"echo": {ID: "echo", Name: "Echo", Worker: "echo", Inputs: Fields{"text": field}, Outputs: Fields{"language": field}}}}
		if err = version.Validate(); err != nil {
			test.Fatal(name, err)
		}
	}
}
