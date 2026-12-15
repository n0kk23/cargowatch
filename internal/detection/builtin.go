package detection

import (
	"fmt"

	auditv1 "k8s.io/apiserver/pkg/apis/audit/v1"

	"cargowatch/internal/event/audit"
)

const (
	AcceptedPodExecRule     = "accepted-pods-exec"
	PodExecProcessRule      = "pods-exec-process"
	DeniedAuthorizationRule = "kubernetes-authorization-denied"
	ClusterAdminBindingRule = "kubernetes-cluster-admin-binding-written"
)

func BuiltinRules() []Rule {
	return []Rule{
		{ID: AcceptedPodExecRule,
			Source: KubernetesAudit,
			Condition: fmt.Sprintf(
				`hasTarget && apiGroup == "" && resource == "pods" && subresource == "exec" && outcome == %q && stage == %q`,
				audit.OutcomeAccepted, auditv1.StageResponseComplete,
			),
		},
		{ID: DeniedAuthorizationRule,
			Source: KubernetesAudit,
			Condition: fmt.Sprintf(
				"stage == %q && outcome == %q && authorizationDecision == %q",
				auditv1.StageResponseComplete, audit.OutcomeForbidden, audit.AuthorizationForbid,
			),
		},
		{ID: ClusterAdminBindingRule,
			Source:    KubernetesAudit,
			Condition: `rbacRoleKind == "ClusterRole" && rbacRoleName == "cluster-admin"`,
		},
	}
}
