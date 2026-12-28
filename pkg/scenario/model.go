package scenario

import (
	"fmt"
	"regexp"
)

type Values = map[string]any
type Fields map[string]Field
type Field struct {
	Type     string `json:"type"`
	Required bool   `json:"required,omitempty"`
	Default  any    `json:"default,omitempty"`
}

type NodeType struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	Worker   string `json:"worker"`
	Inputs   Fields `json:"inputs"`
	Outputs  Fields `json:"outputs"`
	Disabled bool   `json:"disabled"`
	Revision int    `json:"revision"`
}

type Definition struct {
	SchemaVersion int    `json:"schemaVersion"`
	Inputs        Fields `json:"inputs"`
	Nodes         []Node `json:"nodes"`
	Edges         []Edge `json:"edges"`
}

type Version struct {
	Definition
	Types map[string]NodeType `json:"types"`
}

type Node struct {
	ID         string             `json:"id"`
	Name       string             `json:"name,omitempty"`
	Kind       string             `json:"kind"`
	Join       string             `json:"join,omitempty"`
	NodeTypeID string             `json:"nodeTypeId,omitempty"`
	Manual     bool               `json:"manual,omitempty"`
	Retry      Retry              `json:"retry,omitempty"`
	Input      Mapping            `json:"input,omitempty"`
	Candidates map[string]Mapping `json:"candidates,omitempty"`
	Selection  string             `json:"selection,omitempty"`
	Branches   []Branch           `json:"branches,omitempty"`
	Default    string             `json:"default,omitempty"`
}

type Retry struct {
	Max        int `json:"max"`
	IntervalMS int `json:"intervalMs"`
}

type Mapping map[string]Reference
type Reference struct {
	Source string `json:"source"`
	Node   string `json:"node,omitempty"`
	Field  string `json:"field,omitempty"`
	Value  any    `json:"value,omitempty"`
}

type Edge struct {
	From   string `json:"from"`
	To     string `json:"to"`
	Branch string `json:"branch,omitempty"`
}

type Branch struct {
	ID    string       `json:"id"`
	Logic string       `json:"logic"`
	Tests []Comparison `json:"tests"`
}

type Comparison struct {
	Left  Reference `json:"left"`
	Op    string    `json:"op"`
	Right Reference `json:"right"`
}

var identifier = regexp.MustCompile("^[a-zA-Z0-9_-]{1,64}$")
var worker = regexp.MustCompile("^[a-zA-Z0-9_]{1,32}$")

func TypeOf(value any) string {
	switch value.(type) {
	case string:
		return "string"
	case float64, int, int64:
		return "number"
	case bool:
		return "boolean"
	case []any:
		return "array"
	case Values:
		return "object"
	}
	return ""
}

func (fields Fields) Validate() error {
	for name, field := range fields {
		switch field.Type {
		case "string", "number", "boolean", "array", "object":
		default:
			return fmt.Errorf("%s: invalid field type", name)
		}
		if name == "" || field.Default != nil && TypeOf(field.Default) != field.Type {
			return fmt.Errorf("%s: invalid name or default", name)
		}
	}
	return nil
}

func (ability NodeType) Validate() error {
	if !identifier.MatchString(ability.ID) || ability.Name == "" || !worker.MatchString(ability.Worker) || len(ability.Inputs) > 100 {
		return fmt.Errorf("invalid node type or worker")
	}
	if err := ability.Inputs.Validate(); err != nil {
		return err
	}
	return ability.Outputs.Validate()
}

// Apply fills defaults in a fresh map so approved inputs remain immutable.
func (fields Fields) Apply(values Values, strict bool) (Values, error) {
	output := Values{}
	for name, value := range values {
		field, ok := fields[name]
		if !ok && strict {
			return nil, fmt.Errorf("%s: undeclared field", name)
		}
		if ok && TypeOf(value) != field.Type {
			return nil, fmt.Errorf("%s: expected %s", name, field.Type)
		}
		output[name] = value
	}
	for name, field := range fields {
		if _, ok := output[name]; ok {
			continue
		}
		if field.Default != nil {
			output[name] = field.Default
		} else if field.Required {
			return nil, fmt.Errorf("%s: required", name)
		}
	}
	return output, nil
}
