package alert

import (
	"uuid"

	"cargowatch/internal/detection"
)

type Key struct {
	OccurredUS int64            `json:"occurredAtMicros"`
	Source     detection.Source `json:"source"`
	RuleID     string           `json:"ruleId"`
	EventKey   string           `json:"eventKey"`
}

func (record Event) CursorKey() Key {
	return Key{
		OccurredUS: record.OccurredAt.UnixMicro(),
		Source:     record.Source,
		RuleID:     record.RuleID,
		EventKey:   record.EventKey,
	}
}

type Query struct {
	ClusterID uuid.UUID
	Namespace string
	RuleID    string
	FromUS    int64
	ThroughUS int64
	After     *Key
	Limit     int
	Status    Status
}
