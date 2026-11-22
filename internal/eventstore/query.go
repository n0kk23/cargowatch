package eventstore

import "cargowatch/internal/audit"

type Key struct {
	RequestedUS int64  `json:"t"`
	ClusterID   string `json:"c"`
	AuditID     string `json:"a"`
	Stage       string `json:"s"`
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
	Outcome   string
	Verb      string
	After     *Key
	Limit     int
}
