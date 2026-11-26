package exec

import (
	"errors"
	"time"
)

var ErrEventNotFound = errors.New("audit event not found")

type Search struct {
	OrganizationID string
	ClusterID      string
	Namespace      string
	Pod            string
	PodUID         string
	Container      string
	From           time.Time
	Through        time.Time
	Limit          uint64
}
