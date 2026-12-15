package audit

import (
	"time"

	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	auditv1 "k8s.io/apiserver/pkg/apis/audit/v1"
)

type Identity struct {
	Username string   `json:"username,omitempty"`
	UID      string   `json:"uid,omitempty"`
	Groups   []string `json:"groups,omitempty"`
}

type Resource struct {
	Group       string `json:"apiGroup,omitempty"`
	Resource    string `json:"resource"`
	Subresource string `json:"subresource,omitempty"`
	Namespace   string `json:"namespace,omitempty"`
	Name        string `json:"name,omitempty"`
	UID         string `json:"uid,omitempty"`
}

type ExecOptions struct {
	Command []string `json:"command,omitempty"`
	Stdin   *bool    `json:"stdin,omitempty"`
	Stdout  *bool    `json:"stdout,omitempty"`
	Stderr  *bool    `json:"stderr,omitempty"`
	TTY     *bool    `json:"tty,omitempty"`
}

// RBACBinding describes a successful binding write with subjects, excluding dry-run.
type RBACBinding struct {
	RoleRef  rbacv1.RoleRef   `json:"roleRef"`
	Subjects []rbacv1.Subject `json:"subjects"`
}

type AuthorizationDecision string

const (
	AuthorizationAllow  AuthorizationDecision = "allow"
	AuthorizationForbid AuthorizationDecision = "forbid"
)

type Outcome string

const (
	OutcomeUnspecified     Outcome = ""
	OutcomeAccepted        Outcome = "accepted"
	OutcomeRedirected      Outcome = "redirected"
	OutcomeUnauthenticated Outcome = "unauthenticated"
	OutcomeForbidden       Outcome = "forbidden"
	OutcomeRequestError    Outcome = "request_error"
	OutcomeServerError     Outcome = "server_error"
	OutcomeUnknown         Outcome = "unknown"
)

type Event struct {
	ClusterID             string                `json:"clusterId"`
	AuditID               string                `json:"auditId"`
	Stage                 auditv1.Stage         `json:"stage"`
	Level                 auditv1.Level         `json:"level,omitempty"`
	RequestedAt           time.Time             `json:"requestedAt"`
	ObservedAt            time.Time             `json:"observedAt"`
	Actor                 Identity              `json:"actor"`
	Impersonated          *Identity             `json:"impersonated,omitempty"`
	SourceIPs             []string              `json:"sourceIps,omitempty"`
	UserAgent             string                `json:"userAgent,omitempty"`
	ClientHint            string                `json:"clientHint"`
	Verb                  string                `json:"verb"`
	Target                *Resource             `json:"target,omitempty"`
	ExecContainer         string                `json:"execContainer,omitempty"`
	ExecOptions           *ExecOptions          `json:"execOptions,omitempty"`
	RBACBinding           *RBACBinding          `json:"rbacBinding,omitempty"`
	StatusCode            int                   `json:"statusCode,omitempty"`
	StatusReason          metav1.StatusReason   `json:"statusReason,omitempty"`
	Outcome               Outcome               `json:"outcome"`
	AuthorizationDecision AuthorizationDecision `json:"authorizationDecision,omitempty"`
	AuthorizationReason   string                `json:"authorizationReason,omitempty"`
}
