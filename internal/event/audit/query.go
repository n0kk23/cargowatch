package audit

import (
	"time"

	auditv1 "k8s.io/apiserver/pkg/apis/audit/v1"
)

type Key struct {
	RequestedUS int64         `json:"requestedAtMicros"`
	ClusterID   string        `json:"clusterId"`
	AuditID     string        `json:"auditId"`
	Stage       auditv1.Stage `json:"stage"`
}

func (record Event) CursorKey() Key {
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
	Outcome   Outcome
	Verb      string
	From      *time.Time
	Through   *time.Time
	After     *Key
	Limit     int
}
