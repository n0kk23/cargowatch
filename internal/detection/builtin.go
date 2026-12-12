package detection

import (
	"fmt"

	auditv1 "k8s.io/apiserver/pkg/apis/audit/v1"

	"cargowatch/internal/event/audit"
)

func BuiltinRules() []Rule {
	return []Rule{{
		ID:     "accepted-pods-exec",
		Source: KubernetesAudit,
		Condition: fmt.Sprintf(
			`hasTarget && apiGroup == "" && resource == "pods" && subresource == "exec" && outcome == %q && stage == %q`,
			audit.OutcomeAccepted, auditv1.StageResponseComplete,
		),
	}}
}
