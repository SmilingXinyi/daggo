package scenario

import (
	"encoding/json"
	"os"
	"testing"
)

func TestExampleGraphs(test *testing.T) {
	for _, name := range []string{"approval", "condition"} {
		data, err := os.ReadFile("../../examples/" + name + ".json")
		if err != nil {
			test.Fatal(err)
		}
		var version Version
		if err = json.Unmarshal(data, &version); err != nil {
			test.Fatal(err)
		}
		if err = version.Validate(); err != nil {
			test.Fatal(name, err)
		}
	}
}
