package podsecurity

import (
	"time"
	"uuid"
)

type Key struct {
	ObservedAtMicros int64     `json:"observedAtMicros"`
	ID               uuid.UUID `json:"id"`
}

func (e Event) CursorKey() Key {
	return Key{ObservedAtMicros: e.ObservedAt.UnixMicro(), ID: e.ID}
}

type Query struct {
	ClusterID uuid.UUID
	Namespace string
	PodUID    string
	From      *time.Time
	Through   *time.Time
	After     *Key
	Limit     int
}
