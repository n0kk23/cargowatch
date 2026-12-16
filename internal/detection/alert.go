package detection

import (
	"encoding/json"

	"cargowatch/internal/event/exec"
)

type Alert struct {
	RuleID      string
	Source      Source
	ClusterID   string
	Namespace   string
	EventTimeUS int64
	EventKey    json.RawMessage
	Sequence    *exec.Sequence
	Version     uint64
}
