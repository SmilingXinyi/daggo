package scenario

import (
	"fmt"
	"maps"
)

// Validate checks structural reachability before resolving references in topological order.
func (version Version) Validate() error {
	if version.SchemaVersion != 1 || len(version.Nodes) > 512 || len(version.Edges) > 4096 {
		return fmt.Errorf("invalid schema version or graph size")
	}
	if err := version.Inputs.Validate(); err != nil {
		return err
	}
	nodes := map[string]Node{}
	incoming := map[string][]Edge{}
	outgoing := map[string][]Edge{}
	start, end := "", ""
	for _, node := range version.Nodes {
		if !identifier.MatchString(node.ID) || nodes[node.ID].ID != "" {
			return fmt.Errorf("%s.id: invalid or duplicate", node.ID)
		}
		nodes[node.ID] = node
		if node.Join != "" && node.Join != "all" && node.Join != "any" {
			return fmt.Errorf("%s.join: invalid", node.ID)
		}
		if node.Kind != "business" && (node.Manual || node.NodeTypeID != "" || node.Retry != (Retry{})) {
			return fmt.Errorf("%s: business options on local node", node.ID)
		}
		if node.Kind != "condition" && (node.Selection != "" || len(node.Branches) > 0 || node.Default != "") {
			return fmt.Errorf("%s: unexpected condition", node.ID)
		}
		switch node.Kind {
		case "start":
			if node.Join == "any" {
				return fmt.Errorf("%s.join: start has no candidates", node.ID)
			}
			if start != "" {
				return fmt.Errorf("duplicate start")
			}
			start = node.ID
		case "end":
			if end != "" {
				return fmt.Errorf("duplicate end")
			}
			end = node.ID
		case "business":
			ability, ok := version.Types[node.NodeTypeID]
			if !ok || ability.Disabled || ability.Validate() != nil || ability.ID != node.NodeTypeID {
				return fmt.Errorf("%s.nodeTypeId: unavailable", node.ID)
			}
			if node.Retry.Max < 0 || node.Retry.Max > 100 || node.Retry.IntervalMS < 0 || node.Retry.IntervalMS > 86400000 {
				return fmt.Errorf("%s.retry: out of range", node.ID)
			}
		case "condition":
			if node.Selection != "single" && node.Selection != "multiple" || len(node.Branches) == 0 {
				return fmt.Errorf("%s.selection: invalid", node.ID)
			}
		default:
			return fmt.Errorf("%s.kind: invalid", node.ID)
		}
	}
	if start == "" || end == "" {
		return fmt.Errorf("start and end required")
	}
	seen := map[Edge]bool{}
	for _, edge := range version.Edges {
		if nodes[edge.From].ID == "" || nodes[edge.To].ID == "" || edge.From == end || edge.To == start || seen[edge] || (nodes[edge.From].Kind == "condition") != (edge.Branch != "") {
			return fmt.Errorf("edges: invalid %+v", edge)
		}
		seen[edge] = true
		incoming[edge.To] = append(incoming[edge.To], edge)
		outgoing[edge.From] = append(outgoing[edge.From], edge)
	}
	remaining := map[string]int{}
	ancestors := map[string]map[string]bool{}
	for id := range nodes {
		remaining[id] = len(incoming[id])
		if id != start && remaining[id] == 0 || id != end && len(outgoing[id]) == 0 {
			return fmt.Errorf("%s: disconnected", id)
		}
	}
	queue := []string{start}
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]
		all := map[string]bool{}
		sources := map[string]bool{}
		for _, edge := range incoming[id] {
			sources[edge.From] = true
			all[edge.From] = true
			maps.Copy(all, ancestors[edge.From])
		}
		ancestors[id] = all
		node := nodes[id]
		if node.Join == "any" {
			for source := range node.Candidates {
				if !sources[source] {
					return fmt.Errorf("%s.candidates.%s: invalid source", id, source)
				}
			}
			for source := range sources {
				available := maps.Clone(ancestors[source])
				available[source] = true
				mapping := Mapping{}
				maps.Copy(mapping, node.Input)
				maps.Copy(mapping, node.Candidates[source])
				if err := version.validateNode(node, mapping, available, outgoing[id]); err != nil {
					return fmt.Errorf("%s.candidates.%s: %w", id, source, err)
				}
			}
		} else {
			if len(node.Candidates) > 0 {
				return fmt.Errorf("%s.candidates: requires any", id)
			}
			if err := version.validateNode(node, node.Input, all, outgoing[id]); err != nil {
				return fmt.Errorf("%s.%w", id, err)
			}
		}
		for _, edge := range outgoing[id] {
			remaining[edge.To]--
			if remaining[edge.To] == 0 {
				queue = append(queue, edge.To)
			}
		}
	}
	if len(ancestors) != len(nodes) {
		return fmt.Errorf("edges: cycle detected")
	}
	return nil
}

func (version Version) validateNode(node Node, mapping Mapping, available map[string]bool, outgoing []Edge) error {
	resolve := func(reference Reference) string {
		switch reference.Source {
		case "literal":
			return TypeOf(reference.Value)
		case "task":
			return version.Inputs[reference.Field].Type
		case "output":
			if available[reference.Node] {
				for _, source := range version.Nodes {
					if source.ID == reference.Node && source.Kind == "business" {
						return version.Types[source.NodeTypeID].Outputs[reference.Field].Type
					}
				}
			}
		}
		return ""
	}
	fields := version.Types[node.NodeTypeID].Inputs

	for name, reference := range mapping {
		kind := resolve(reference)
		if name == "" || kind == "" || node.Kind != "end" && (node.Kind != "business" || fields[name].Type != kind) {
			return fmt.Errorf("input.%s: invalid reference or type", name)
		}
	}
	for name, field := range fields {
		if _, exists := mapping[name]; !exists && field.Required && field.Default == nil {
			return fmt.Errorf("input.%s: missing mapping", name)
		}
	}
	if node.Kind != "condition" {
		return nil
	}
	exits := map[string]bool{}
	if node.Default != "" {
		exits[node.Default] = false
	}
	for _, branch := range node.Branches {
		_, duplicate := exits[branch.ID]
		if duplicate || branch.ID == "" || branch.Logic != "AND" && branch.Logic != "OR" || len(branch.Tests) == 0 {
			return fmt.Errorf("branches.%s: invalid", branch.ID)
		}
		exits[branch.ID] = false
		for _, test := range branch.Tests {
			kind := resolve(test.Left)
			if kind == "" || kind != resolve(test.Right) {
				return fmt.Errorf("branches.%s: incompatible values", branch.ID)
			}
			switch test.Op {
			case "eq", "ne":
			case "gt", "ge", "lt", "le":
				if kind != "number" {
					return fmt.Errorf("branches.%s: requires number", branch.ID)
				}
			default:
				return fmt.Errorf("branches.%s: invalid operator", branch.ID)
			}
		}
	}
	for _, edge := range outgoing {
		if _, exists := exits[edge.Branch]; !exists {
			return fmt.Errorf("unknown branch %s", edge.Branch)
		}
		exits[edge.Branch] = true
	}
	for name, used := range exits {
		if !used {
			return fmt.Errorf("unconnected branch %s", name)
		}
	}
	return nil
}
