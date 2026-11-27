package runtimeevent

import "time"

type ProcessType string

const (
	ProcessTypeUnspecified ProcessType = ""
	ProcessExec            ProcessType = "process_exec"
	ProcessExit            ProcessType = "process_exit"
)

func (value ProcessType) Valid() bool {
	return value == ProcessExec || value == ProcessExit
}

type ProcessEvent struct {
	ClusterID  string      `json:"clusterId"`
	Node       string      `json:"node"`
	OccurredAt time.Time   `json:"occurredAt"`
	Type       ProcessType `json:"type"`

	Namespace      string `json:"namespace"`
	Pod            string `json:"pod"`
	PodUID         string `json:"podUid,omitempty"`
	Container      string `json:"container,omitempty"`
	ContainerID    string `json:"containerId,omitempty"`
	ContainerImage string `json:"containerImage,omitempty"`

	ExecID       string     `json:"execId"`
	ParentExecID string     `json:"parentExecId,omitempty"`
	PID          *uint32    `json:"pid,omitempty"`
	UID          *uint32    `json:"uid,omitempty"`
	Binary       string     `json:"binary,omitempty"`
	StartedAt    *time.Time `json:"startedAt,omitempty"`

	ExitStatus *uint32 `json:"exitStatus,omitempty"`
	ExitSignal string  `json:"exitSignal,omitempty"`
}
