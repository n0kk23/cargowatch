package detection

import (
	"cargowatch/internal/event/audit"
	"cargowatch/internal/event/process"
)

// Source selects the event model available to the rule.
type Source string

const (
	KubernetesAudit Source = "kubernetes_audit"
	Tetragon        Source = "tetragon"
)

// Rule defines a boolean CEL condition for a single event.
type Rule struct {
	ID        string
	Source    Source
	Condition string
}

type Match[K audit.Key | process.Key] struct {
	RuleID   string
	EventKey K
}
