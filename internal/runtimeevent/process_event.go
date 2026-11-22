package runtimeevent

import "time"

const (
	ProcessExec = "process_exec"
	ProcessExit = "process_exit"
)

type ProcessEvent struct {
	ClusterID  string    `json:"cluster_id"`
	Node       string    `json:"node"`
	OccurredAt time.Time `json:"occurred_at"`
	Type       string    `json:"type"`

	Namespace      string `json:"namespace"`
	Pod            string `json:"pod"`
	PodUID         string `json:"pod_uid,omitempty"`
	Container      string `json:"container,omitempty"`
	ContainerID    string `json:"container_id,omitempty"`
	ContainerImage string `json:"container_image,omitempty"`

	ExecID       string     `json:"exec_id"`
	ParentExecID string     `json:"parent_exec_id,omitempty"`
	PID          *uint32    `json:"pid,omitempty"`
	UID          *uint32    `json:"uid,omitempty"`
	Binary       string     `json:"binary,omitempty"`
	StartedAt    *time.Time `json:"started_at,omitempty"`

	ExitStatus *uint32 `json:"exit_status,omitempty"`
	ExitSignal string  `json:"exit_signal,omitempty"`
}
