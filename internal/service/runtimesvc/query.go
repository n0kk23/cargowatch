package runtimesvc

import "cargowatch/internal/runtimeevent"

type Key struct {
	OccurredUS int64                    `json:"t"`
	ClusterID  string                   `json:"c"`
	Node       string                   `json:"n"`
	ExecID     string                   `json:"e"`
	Type       runtimeevent.ProcessType `json:"k"`
}

func KeyOf(record runtimeevent.ProcessEvent) Key {
	return Key{
		OccurredUS: record.OccurredAt.UnixMicro(),
		ClusterID:  record.ClusterID,
		Node:       record.Node,
		ExecID:     record.ExecID,
		Type:       record.Type,
	}
}

type Query struct {
	ClusterID string
	Namespace string
	Pod       string
	Container string
	Type      runtimeevent.ProcessType
	ExecID    string
	After     *Key
	Limit     int
}
