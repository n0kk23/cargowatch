package image

type Key struct {
	OccurredUS int64  `json:"occurredAtMicros"`
	ClusterID  string `json:"clusterId"`
	Node       string `json:"node"`
	Source     Source `json:"source"`
	ID         string `json:"eventId"`
}

func KeyOf(event Event) Key {
	return Key{
		OccurredUS: event.OccurredAt.UnixMicro(),
		ClusterID:  event.ClusterID,
		Node:       event.Node,
		Source:     event.Source,
		ID:         event.ID,
	}
}

type Query struct {
	OrganizationID string
	ClusterID      string
	Node           string
	PodUID         string
	ImageID        string
	Kind           Kind
	After          *Key
	Limit          int
}
