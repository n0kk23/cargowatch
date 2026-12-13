package detection

import (
	"errors"
	"io"
	"os"

	"go.yaml.in/yaml/v3"
)

// LoadRules adds installation rules to the built-in rules. Rule IDs must remain
// stable across deployments because they participate in the identity of an alert.
func LoadRules(path string) (*Engine, error) {
	rules := BuiltinRules()
	if path == "" {
		return Compile(rules)
	}

	file, err := os.Open(path)
	if err != nil {
		return nil, errors.New("open detection rules file")
	}
	defer func() { _ = file.Close() }()

	var config struct {
		Rules *[]Rule `yaml:"rules"`
	}
	decoder := yaml.NewDecoder(file)
	decoder.KnownFields(true)
	if err := decoder.Decode(&config); err != nil {
		return nil, errors.New("decode detection rules file")
	}
	if config.Rules == nil {
		return nil, errors.New("detection rules file requires a rules list")
	}
	var trailing yaml.Node
	if err := decoder.Decode(&trailing); err != io.EOF {
		return nil, errors.New("detection rules file must contain one YAML document")
	}
	for _, rule := range *config.Rules {
		if rule.ID == PodExecProcessRule {
			return nil, errors.New("detection rule ID pods-exec-process is reserved")
		}
	}
	return Compile(append(rules, (*config.Rules)...))
}
