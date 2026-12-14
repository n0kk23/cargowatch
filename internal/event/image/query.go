package image

type Key struct {
	OccurredUS int64  `json:"occurredAtMicros"`
	ClusterID  string `json:"clusterId"`
	Node       string `json:"node"`
	Source     Source `json:"source"`
	ID         string `json:"eventId"`
}

func (event Event) CursorKey() Key {
	return Key{
		OccurredUS: event.OccurredAt.UnixMicro(),
		ClusterID:  event.ClusterID,
		Node:       event.Node,
		Source:     event.Source,
		ID:         event.ID,
	}
}

type Query struct {
	ClusterID string
	Namespace string
	Node      string
	PodUID    string
	ImageID   string
	Kind      Kind
	After     *Key
	Limit     int
}
