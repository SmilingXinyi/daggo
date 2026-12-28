package dag_engine

import (
	"fmt"
	"maps"
	"reflect"

	"github.com/SmilingXinyi/daggo/pkg/scenario"
)

func (state *Snapshot) resolve(reference scenario.Reference) (any, bool) {
	switch reference.Source {
	case "literal":
		return reference.Value, true
	case "task":
		value, ok := state.Input[reference.Field]
		return value, ok
	case "output":
		value, ok := state.Nodes[reference.Node].Output[reference.Field]
		return value, ok
	}
	return nil, false
}

func (state *Snapshot) mapInput(spec scenario.Node, winner string, version scenario.Version) (scenario.Values, error) {
	mapping := scenario.Mapping{}
	maps.Copy(mapping, spec.Input)
	maps.Copy(mapping, spec.Candidates[winner])
	values := scenario.Values{}
	for name, reference := range mapping {
		value, ok := state.resolve(reference)
		if ok {
			values[name] = value
		} else if spec.Kind == "end" {
			return nil, fmt.Errorf("missing end input %s", name)
		}
	}
	if spec.Kind == "business" {
		return version.Types[spec.NodeTypeID].Inputs.Apply(values, true)
	}
	return values, nil
}

func (state *Snapshot) selectBranches(spec scenario.Node) (map[string]bool, error) {
	selected := map[string]bool{}
	for _, branch := range spec.Branches {
		match := branch.Logic == "AND"
		for _, test := range branch.Tests {
			left, foundLeft := state.resolve(test.Left)
			right, foundRight := state.resolve(test.Right)
			if !foundLeft || !foundRight {
				return nil, fmt.Errorf("%s: missing comparison value", branch.ID)
			}
			equal := reflect.DeepEqual(left, right)
			first, second := numeric(left), numeric(right)
			if scenario.TypeOf(left) == "number" {
				equal = first == second
			}
			passed := map[string]bool{"eq": equal, "ne": !equal, "ge": first >= second, "gt": first > second, "lt": first < second, "le": first <= second}[test.Op]
			if branch.Logic == "AND" {
				match = match && passed
			} else {
				match = match || passed
			}
		}
		if match {
			selected[branch.ID] = true
			if spec.Selection == "single" {
				break
			}
		}
	}
	if len(selected) == 0 && spec.Default != "" {
		selected[spec.Default] = true
	}
	return selected, nil
}

func numeric(value any) float64 {
	switch number := value.(type) {
	case int:
		return float64(number)
	case int64:
		return float64(number)
	case float64:
		return number
	}
	return 0
}
