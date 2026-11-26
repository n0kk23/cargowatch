package audit

import (
	auditv1 "k8s.io/apiserver/pkg/apis/audit/v1"
)

type Key struct {
	RequestedUS int64         `json:"requestedAtMicros"`
	ClusterID   string        `json:"clusterId"`
	AuditID     string        `json:"auditId"`
	Stage       auditv1.Stage `json:"stage"`
}

func KeyOf(record Event) Key {
	return Key{
		RequestedUS: record.RequestedAt.UnixMicro(),
		ClusterID:   record.ClusterID,
		AuditID:     record.AuditID,
		Stage:       record.Stage,
	}
}

type Query struct {
	OrganizationID string
	ClusterID      string
	Actor          string
	Namespace      string
	Outcome        Outcome
	Verb           string
	After          *Key
	Limit          int
}
