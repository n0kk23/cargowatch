package timeline

import (
	"time"

	"cargowatch/internal/detection"
	"cargowatch/internal/event/audit"
	"cargowatch/internal/event/flow"
	"cargowatch/internal/event/process"
)

type Event struct {
	Source     detection.Source `json:"source"`
	OccurredAt time.Time        `json:"occurredAt"`
	Audit      *audit.Event     `json:"audit,omitempty"`
	Process    *process.Event   `json:"process,omitempty"`
	Flow       *flow.Event      `json:"flow,omitempty"`
	Key        Key              `json:"-"`
}

func (record Event) CursorKey() Key {
	return record.Key
}
