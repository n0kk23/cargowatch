package exec

import (
	"time"

	"cargowatch/internal/event/audit"
	"cargowatch/internal/event/flow"
	"cargowatch/internal/event/process"
)

type State string

const (
	StateNotApplicable State = "not_applicable"
	StateNoMatch       State = "no_match"
	StateAmbiguous     State = "ambiguous"
	StatePossible      State = "possible"
)

type Reason string

const (
	ReasonNotSuccessfulPodExec      Reason = "not_successful_pod_exec"
	ReasonNoProcessInWindow         Reason = "no_process_in_window"
	ReasonMultipleProcessesInWindow Reason = "multiple_processes_in_window"
	ReasonOverlappingExecRequests   Reason = "overlapping_exec_requests"
	ReasonSingleProcessInWindow     Reason = "single_process_in_window"
)

type Result struct {
	ClusterID  string          `json:"clusterId"`
	AuditID    string          `json:"auditId"`
	State      State           `json:"state"`
	Reason     Reason          `json:"reason"`
	Audit      audit.Event     `json:"audit"`
	Window     *SearchWindow   `json:"searchWindow,omitempty"`
	Candidates []process.Event `json:"candidates"`
	Exits      []process.Event `json:"exits"`
	Truncated  bool            `json:"truncated,omitempty"`
	Network    *NetworkContext `json:"network,omitempty"`
}

type NetworkContext struct {
	Flows     []flow.Event `json:"flows"`
	Truncated bool         `json:"truncated"`
}

type SearchWindow struct {
	From    time.Time `json:"from"`
	Through time.Time `json:"through"`
}

type Sequence struct {
	AuditKey    audit.Key     `json:"-"`
	Namespace   string        `json:"-"`
	State       State         `json:"state"`
	Reason      Reason        `json:"reason"`
	ProcessKeys []process.Key `json:"processKeys"`
	Truncated   bool          `json:"truncated,omitempty"`
}

type SequenceMatches struct {
	Sequences []Sequence
	Version   uint64
}
