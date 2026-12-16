package exec

import (
	"errors"
	"time"
)

var ErrEventNotFound = errors.New("audit event not found")

type Search struct {
	ClusterID string
	Namespace string
	Pod       string
	PodUID    string
	Container string
	From      time.Time
	Through   time.Time
	Limit     uint64
}

type SequenceCompetition struct {
	AuditID        string
	Search         Search
	CompletedAfter time.Time
}
