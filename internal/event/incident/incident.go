package incident

import (
	"errors"
	"time"
	"uuid"

	"cargowatch/internal/event/alert"
)

type Status string

const (
	Open          Status = "open"
	Investigating Status = "investigating"
	Resolved      Status = "resolved"
)

func (v Status) Valid() bool { return v == Open || v == Investigating || v == Resolved }

type Severity string

const (
	Low      Severity = "low"
	Medium   Severity = "medium"
	High     Severity = "high"
	Critical Severity = "critical"
)

func (v Severity) Valid() bool { return v == Low || v == Medium || v == High || v == Critical }

var (
	ErrNotFound = errors.New("incident not found")
	ErrConflict = errors.New("incident changed, reload before editing")
	ErrEvidence = errors.New("alert not found in incident scope")
)

// ValidationError only carries messages written by the incident service.
type ValidationError struct{ message string }

func Invalid(message string) *ValidationError { return &ValidationError{message: message} }

func (e *ValidationError) Error() string { return e.message }

type Scope struct {
	ClusterID uuid.UUID `json:"clusterId"`
	Namespace string    `json:"namespace"`
}

type Summary struct {
	Scope
	ID         uuid.UUID `json:"id"`
	Revision   uuid.UUID `json:"revision"`
	Title      string    `json:"title"`
	Severity   Severity  `json:"severity"`
	Status     Status    `json:"status"`
	Assignee   string    `json:"assignee,omitempty"`
	AlertCount int       `json:"alertCount"`
	CreatedAt  time.Time `json:"createdAt"`
	UpdatedAt  time.Time `json:"updatedAt"`
}

type Edit struct {
	Title      string     `json:"title,omitempty"`
	Severity   Severity   `json:"severity,omitempty"`
	Status     Status     `json:"status,omitempty"`
	Assignee   *string    `json:"assignee,omitempty"`
	Add        []alert.ID `json:"addAlertIds,omitempty"`
	Remove     []alert.ID `json:"removeAlertIds,omitempty"`
	Note       string     `json:"note,omitempty"`
	Resolution string     `json:"resolution,omitempty"`
}

type Change struct {
	Edit
	Revision uuid.UUID  `json:"revision"`
	At       time.Time  `json:"at"`
	Actor    *uuid.UUID `json:"actor,omitempty"`
}

type Record struct {
	Summary
	History []Change `json:"history"`
}

type Investigation struct {
	Record
	Resolution string        `json:"resolution,omitempty"`
	Alerts     []alert.Event `json:"alerts"`
	Missing    []alert.ID    `json:"missingAlertIds,omitempty"`
}

type Key struct {
	UpdatedUS int64     `json:"updatedAtMicros"`
	ID        uuid.UUID `json:"id"`
}

func (s Summary) CursorKey() Key { return Key{UpdatedUS: s.UpdatedAt.UnixMicro(), ID: s.ID} }

type Query struct {
	Scope
	Status   Status
	Severity Severity
	Assignee string
	Search   string
	Limit    int
	After    *Key
}
