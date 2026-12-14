package cluster

import (
	"errors"
	"time"
	"uuid"

	ingestservice "cargowatch/internal/ingest/service"
)

var (
	ErrClusterNotFound = errors.New("cluster not found")
	ErrVersionConflict = errors.New("cluster version conflict")
	ErrInvalidVersion  = errors.New("cluster version must be positive")
	ErrInvalidName     = errors.New("invalid cluster name")
)

type Status string

const (
	Pending  Status = "pending"
	Active   Status = "active"
	Disabled Status = "disabled"
)

type Cluster struct {
	ID                   uuid.UUID
	Name                 string
	IsEnabled            bool
	Version              int64
	CreatedAt            time.Time
	UpdatedAt            time.Time
	FirstReadyAt         *time.Time
	LastProcessedBatchAt *time.Time
	AgentSources         []AgentSource
	SourceProgress       []SourceProgress
}

func (c Cluster) Status() Status {
	switch {
	case !c.IsEnabled:
		return Disabled
	case c.FirstReadyAt == nil:
		return Pending
	default:
		return Active
	}
}

type AgentSource struct {
	AgentID               uuid.UUID
	NodeName              string
	Source                ingestservice.Source
	AgentVersion          string
	ReportedAt            time.Time
	ReportIntervalSeconds *int32
}

type SourceProgress struct {
	Source               ingestservice.Source
	LastProcessedBatchAt time.Time
}
