package flow

type Key struct {
	ClusterID  string `json:"clusterId"`
	ObservedUS int64  `json:"observedAtMicros"`
	ID         string `json:"flowId"`
}

func (record Event) CursorKey() Key {
	return Key{ClusterID: record.ClusterID, ObservedUS: record.ObservedAt.UnixMicro(), ID: record.ID}
}

type Query struct {
	ClusterID string
	Namespace string
	Pod       string
	Protocol  Protocol
	Verdict   Verdict
	After     *Key
	Limit     int
}
