package auditsvc

import (
	auditv1 "k8s.io/apiserver/pkg/apis/audit/v1"

	"cargowatch/internal/audit"
)

type Key struct {
	RequestedUS int64         `json:"t"`
	ClusterID   string        `json:"c"`
	AuditID     string        `json:"a"`
	Stage       auditv1.Stage `json:"s"`
}

func KeyOf(record audit.AccessEvent) Key {
	return Key{
		RequestedUS: record.RequestedAt.UnixMicro(),
		ClusterID:   record.ClusterID,
		AuditID:     record.AuditID,
		Stage:       record.Stage,
	}
}

type Query struct {
	ClusterID string
	Actor     string
	Namespace string
	Outcome   audit.Outcome
	Verb      string
	After     *Key
	Limit     int
}
