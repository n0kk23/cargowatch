package process

type Key struct {
	OccurredUS int64  `json:"occurredAtMicros"`
	ClusterID  string `json:"clusterId"`
	Node       string `json:"node"`
	ExecID     string `json:"execId"`
	Type       Type   `json:"type"`
}

func (record Event) CursorKey() Key {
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
	Type      Type
	ExecID    string
	After     *Key
	Limit     int
}
