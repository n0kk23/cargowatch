package timeline

import (
	"time"

	"cargowatch/internal/detection"
)

type Key struct {
	OccurredUS int64            `json:"occurredAtMicros"`
	Source     detection.Source `json:"source"`
	ID         string           `json:"id"`
	Node       string           `json:"node"`
	Kind       string           `json:"kind"`
}

type Query struct {
	ClusterID             string
	Namespace             string
	RestrictFlowNamespace bool
	Pod                   string
	From                  time.Time
	Through               time.Time
	After                 *Key
	Limit                 int
}
