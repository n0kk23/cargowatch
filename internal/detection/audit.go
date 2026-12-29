package detection

import (
	"github.com/google/cel-go/cel"
	rbacv1 "k8s.io/api/rbac/v1"

	"cargowatch/internal/event/audit"
)

func auditVariables() []cel.EnvOption {
	return []cel.EnvOption{
		cel.Variable("clusterId", cel.StringType),
		cel.Variable("stage", cel.StringType),
		cel.Variable("actor", cel.StringType),
		cel.Variable("verb", cel.StringType),
		cel.Variable("hasTarget", cel.BoolType),
		cel.Variable("apiGroup", cel.StringType),
		cel.Variable("resource", cel.StringType),
		cel.Variable("subresource", cel.StringType),
		cel.Variable("kubernetesNamespace", cel.StringType),
		cel.Variable("resourceName", cel.StringType),
		cel.Variable("resourceUid", cel.StringType),
		cel.Variable("execContainer", cel.StringType),
		cel.Variable("statusCode", cel.IntType),
		cel.Variable("outcome", cel.StringType),
		cel.Variable("authorizationDecision", cel.StringType),
		cel.Variable("rbacRoleKind", cel.StringType),
		cel.Variable("rbacRoleName", cel.StringType),
	}
}

func (e *Engine) MatchAudit(record audit.Event) ([]Match[audit.Key], error) {
	return e.matchAudit(record, nil)
}

func (e *Engine) matchAudit(record audit.Event, settings map[string]bool) ([]Match[audit.Key], error) {
	if len(e.auditRules) == 0 {
		return nil, nil
	}

	var target audit.Resource
	if record.Target != nil {
		target = *record.Target
	}
	var role rbacv1.RoleRef
	if record.RBACBinding != nil {
		role = record.RBACBinding.RoleRef
	}

	input, err := cel.NewActivation(map[string]any{
		"clusterId":             record.ClusterID,
		"stage":                 string(record.Stage),
		"actor":                 record.Actor.Username,
		"verb":                  record.Verb,
		"hasTarget":             record.Target != nil,
		"apiGroup":              target.Group,
		"resource":              target.Resource,
		"subresource":           target.Subresource,
		"kubernetesNamespace":   target.Namespace,
		"resourceName":          target.Name,
		"resourceUid":           target.UID,
		"execContainer":         record.ExecContainer,
		"statusCode":            int64(record.StatusCode),
		"outcome":               string(record.Outcome),
		"authorizationDecision": string(record.AuthorizationDecision),
		"rbacRoleKind":          role.Kind,
		"rbacRoleName":          role.Name,
	})
	if err != nil {
		return nil, err
	}

	return evaluate(e.auditRules, input, record.CursorKey(), settings)
}

func auditNamespace(record audit.Event) string {
	if record.Target == nil {
		return ""
	}
	return record.Target.Namespace
}
