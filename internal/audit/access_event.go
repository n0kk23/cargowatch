package audit

import "time"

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

type AccessEvent struct {
	ClusterID     string    `json:"cluster_id"`
	AuditID       string    `json:"audit_id"`
	Stage         string    `json:"stage"`
	RequestedAt   time.Time `json:"requested_at"`
	ObservedAt    time.Time `json:"observed_at"`
	Actor         Identity  `json:"actor"`
	Impersonated  *Identity `json:"impersonated,omitempty"`
	SourceIPs     []string  `json:"source_ips,omitempty"`
	UserAgent     string    `json:"user_agent,omitempty"`
	ClientHint    string    `json:"client_hint"`
	Verb          string    `json:"verb"`
	Target        *Resource `json:"target,omitempty"`
	ExecContainer string    `json:"exec_container,omitempty"`
	StatusCode    int       `json:"status_code,omitempty"`
	Outcome       string    `json:"outcome"`
}
