package detection

import (
	"github.com/google/cel-go/cel"

	"cargowatch/internal/event/podsecurity"
)

func podSecurityVariables() []cel.EnvOption {
	return []cel.EnvOption{
		cel.Variable("clusterId", cel.StringType),
		cel.Variable("node", cel.StringType),
		cel.Variable("kubernetesNamespace", cel.StringType),
		cel.Variable("pod", cel.StringType),
		cel.Variable("podUid", cel.StringType),
		cel.Variable("initial", cel.BoolType),
		cel.Variable("addedFields", cel.ListType(cel.StringType)),
		cel.Variable("removedFields", cel.ListType(cel.StringType)),
	}
}

func (e *Engine) MatchPodSecurity(record podsecurity.Event) ([]Match[podsecurity.Key], error) {
	if len(e.podSecurityRules) == 0 {
		return nil, nil
	}

	added := make([]string, 0, len(record.Added))
	for _, finding := range record.Added {
		added = append(added, string(finding.Field))
	}
	removed := make([]string, 0, len(record.Removed))
	for _, finding := range record.Removed {
		removed = append(removed, string(finding.Field))
	}
	input, err := cel.NewActivation(map[string]any{
		"clusterId":           record.ClusterID.String(),
		"node":                record.Node,
		"kubernetesNamespace": record.Namespace,
		"pod":                 record.Pod,
		"podUid":              record.PodUID,
		"initial":             record.Initial,
		"addedFields":         added,
		"removedFields":       removed,
	})
	if err != nil {
		return nil, err
	}

	return evaluate(e.podSecurityRules, input, record.CursorKey(), nil)
}
