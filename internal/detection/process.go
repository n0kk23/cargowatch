package detection

import (
	"github.com/google/cel-go/cel"

	"cargowatch/internal/event/process"
)

func processVariables() []cel.EnvOption {
	return []cel.EnvOption{
		cel.Variable("clusterId", cel.StringType),
		cel.Variable("eventType", cel.StringType),
		cel.Variable("node", cel.StringType),
		cel.Variable("kubernetesNamespace", cel.StringType),
		cel.Variable("pod", cel.StringType),
		cel.Variable("podUid", cel.StringType),
		cel.Variable("container", cel.StringType),
		cel.Variable("containerImage", cel.StringType),
		cel.Variable("binary", cel.StringType),
	}
}

func (e *Engine) MatchProcess(record process.Event) ([]Match[process.Key], error) {
	if len(e.processRules) == 0 {
		return nil, nil
	}

	input, err := cel.NewActivation(map[string]any{
		"clusterId":           record.ClusterID,
		"eventType":           string(record.Type),
		"node":                record.Node,
		"kubernetesNamespace": record.Namespace,
		"pod":                 record.Pod,
		"podUid":              record.PodUID,
		"container":           record.Container,
		"containerImage":      record.ContainerImage,
		"binary":              record.Binary,
	})
	if err != nil {
		return nil, err
	}

	return evaluate(e.processRules, input, record.CursorKey(), nil)
}
