package podsecurity

import (
	"time"
	"uuid"
)

type Field string

const (
	HostNetwork        Field = "hostNetwork"
	HostPID            Field = "hostPid"
	HostIPC            Field = "hostIpc"
	HostPath           Field = "hostPath"
	Privileged         Field = "privileged"
	EphemeralContainer Field = "ephemeralContainer"
)

type ContainerKind string

const (
	App       ContainerKind = "app"
	Init      ContainerKind = "init"
	Ephemeral ContainerKind = "ephemeral"
)

type Finding struct {
	Field         Field          `json:"field"`
	Name          *string        `json:"name"`
	Path          *string        `json:"path"`
	ContainerKind *ContainerKind `json:"containerKind"`
}

type Observation struct {
	Node       string    `json:"node"`
	Namespace  string    `json:"namespace"`
	Pod        string    `json:"pod"`
	PodUID     string    `json:"podUid"`
	ObservedAt time.Time `json:"observedAt"`
	Initial    bool      `json:"initial"`
	Added      []Finding `json:"added"`
	Removed    []Finding `json:"removed"`
}

type Event struct {
	ID        uuid.UUID `json:"id"`
	ClusterID uuid.UUID `json:"clusterId"`
	Observation
}
