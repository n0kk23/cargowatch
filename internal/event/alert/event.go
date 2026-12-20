package alert

import (
	"time"

	"cargowatch/internal/detection"
	"cargowatch/internal/event/audit"
	"cargowatch/internal/event/exec"
	"cargowatch/internal/event/flow"
	"cargowatch/internal/event/podsecurity"
	"cargowatch/internal/event/process"
)

type Event struct {
	ID ID `json:"id"`
	State
	ClusterID   string             `json:"clusterId"`
	OccurredAt  time.Time          `json:"occurredAt"`
	Source      detection.Source   `json:"source"`
	RuleID      string             `json:"ruleId"`
	Title       string             `json:"title"`
	Summary     string             `json:"summary,omitempty"`
	EventKey    string             `json:"-"`
	AuditID     string             `json:"auditId,omitempty"`
	Audit       *audit.Event       `json:"audit,omitempty"`
	Sequence    *exec.Sequence     `json:"sequence,omitempty"`
	Flow        *flow.Event        `json:"flow,omitempty"`
	Process     *process.Event     `json:"process,omitempty"`
	PodSecurity *podsecurity.Event `json:"podSecurity,omitempty"`
}
