package audit

import (
	"time"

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

type ClientHint string

const (
	ClientHintUnspecified ClientHint = ""
	ClientHintKubectl     ClientHint = "kubectl"
	ClientHintDashboard   ClientHint = "dashboard"
	ClientHintUnknown     ClientHint = "unknown"
)

type AccessEvent struct {
	ClusterID     string        `json:"clusterId"`
	AuditID       string        `json:"auditId"`
	Stage         auditv1.Stage `json:"stage"`
	RequestedAt   time.Time     `json:"requestedAt"`
	ObservedAt    time.Time     `json:"observedAt"`
	Actor         Identity      `json:"actor"`
	Impersonated  *Identity     `json:"impersonated,omitempty"`
	SourceIPs     []string      `json:"sourceIps,omitempty"`
	UserAgent     string        `json:"userAgent,omitempty"`
	ClientHint    ClientHint    `json:"clientHint"`
	Verb          string        `json:"verb"`
	Target        *Resource     `json:"target,omitempty"`
	ExecContainer string        `json:"execContainer,omitempty"`
	StatusCode    int           `json:"statusCode,omitempty"`
	Outcome       Outcome       `json:"outcome"`
}
