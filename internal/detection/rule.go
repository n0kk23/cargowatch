package detection

import (
	"cargowatch/internal/event/audit"
	"cargowatch/internal/event/flow"
	"cargowatch/internal/event/podsecurity"
	"cargowatch/internal/event/process"
)

// Source selects the event model available to the rule.
type Source string

const (
	KubernetesAudit Source = "kubernetes_audit"
	Tetragon        Source = "tetragon"
	Hubble          Source = "hubble"
	PodSecurity     Source = "pod_security"
)

// Rule defines a boolean CEL condition for a single event.
type Rule struct {
	ID        string `yaml:"id"`
	Source    Source `yaml:"source"`
	Condition string `yaml:"condition"`
}

type eventKey interface {
	audit.Key | process.Key | flow.Key | podsecurity.Key
}

type Match[K eventKey] struct {
	RuleID   string
	EventKey K
}
