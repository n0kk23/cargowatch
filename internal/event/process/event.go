package process

import "time"

type Type string

const (
	TypeUnspecified Type = ""
	Exec            Type = "process_exec"
	Exit            Type = "process_exit"
)

func (value Type) Valid() bool {
	return value == Exec || value == Exit
}

type Event struct {
	ClusterID  string    `json:"clusterId"`
	Node       string    `json:"node"`
	OccurredAt time.Time `json:"occurredAt"`
	Type       Type      `json:"type"`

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
