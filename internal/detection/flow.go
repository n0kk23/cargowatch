package detection

import (
	"github.com/google/cel-go/cel"

	"cargowatch/internal/event/flow"
)

func flowVariables() []cel.EnvOption {
	return []cel.EnvOption{
		cel.Variable("clusterId", cel.StringType),
		cel.Variable("node", cel.StringType),
		cel.Variable("protocol", cel.StringType),
		cel.Variable("verdict", cel.StringType),
		cel.Variable("dropReason", cel.StringType),
		cel.Variable("sourceIp", cel.StringType),
		cel.Variable("sourceNamespace", cel.StringType),
		cel.Variable("sourcePod", cel.StringType),
		cel.Variable("sourcePort", cel.IntType),
		cel.Variable("destinationIp", cel.StringType),
		cel.Variable("destinationNamespace", cel.StringType),
		cel.Variable("destinationPod", cel.StringType),
		cel.Variable("destinationPort", cel.IntType),
	}
}

func (e *Engine) MatchFlow(record flow.Event) ([]Match[flow.Key], error) {
	if len(e.flowRules) == 0 {
		return nil, nil
	}

	// A missing transport port is represented by -1 so rules can distinguish it from port 0.
	sourcePort, destinationPort := int64(-1), int64(-1)
	if record.Source.Port != nil {
		sourcePort = int64(*record.Source.Port)
	}
	if record.Destination.Port != nil {
		destinationPort = int64(*record.Destination.Port)
	}
	input, err := cel.NewActivation(map[string]any{
		"clusterId":            record.ClusterID,
		"node":                 record.Node,
		"protocol":             string(record.Protocol),
		"verdict":              string(record.Verdict),
		"dropReason":           record.DropReason,
		"sourceIp":             record.Source.IP.String(),
		"sourceNamespace":      record.Source.Namespace,
		"sourcePod":            record.Source.PodName,
		"sourcePort":           sourcePort,
		"destinationIp":        record.Destination.IP.String(),
		"destinationNamespace": record.Destination.Namespace,
		"destinationPod":       record.Destination.PodName,
		"destinationPort":      destinationPort,
	})
	if err != nil {
		return nil, err
	}

	return evaluate(e.flowRules, input, record.CursorKey(), nil)
}

// A flow belongs to a namespace only when both endpoints are in it.
func flowNamespace(record flow.Event) string {
	if record.Source.Namespace != record.Destination.Namespace {
		return ""
	}
	return record.Source.Namespace
}
