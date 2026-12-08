package deployment

import "time"

type ChangeKind string

const (
	Added    ChangeKind = "added"
	Removed  ChangeKind = "removed"
	Modified ChangeKind = "modified"
)

type Field string

const (
	Env     Field = "env"
	EnvFrom Field = "envFrom"
)

type SourceKind string

const (
	ConfigMap SourceKind = "configMap"
	Secret    SourceKind = "secret"
)

type Reference struct {
	Kind     SourceKind `json:"kind"`
	Name     string     `json:"name"`
	Key      string     `json:"key,omitempty"`
	Prefix   string     `json:"prefix,omitempty"`
	Optional bool       `json:"optional,omitempty"`
}

type Change struct {
	Container string      `json:"container"`
	Init      bool        `json:"init,omitempty"`
	Field     Field       `json:"field"`
	Variable  string      `json:"variable,omitempty"`
	Kind      ChangeKind  `json:"kind"`
	Before    []Reference `json:"before,omitempty"`
	After     []Reference `json:"after,omitempty"`
}

type Transition struct {
	Namespace          string    `json:"namespace"`
	Deployment         string    `json:"deployment"`
	DeploymentUID      string    `json:"deploymentUid"`
	CreatedAt          time.Time `json:"createdAt"`
	ObservedAt         time.Time `json:"observedAt"`
	PreviousGeneration int64     `json:"previousGeneration"`
	Generation         int64     `json:"generation"`
	Changes            []Change  `json:"changes"`
}

type Event struct {
	ClusterID string `json:"clusterId"`
	Transition
}
