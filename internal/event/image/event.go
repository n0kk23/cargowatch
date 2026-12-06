package image

import (
	"time"

	corev1 "k8s.io/api/core/v1"
)

type Kind string

const (
	Used       Kind = "used"
	Pulled     Kind = "pulled"
	PullFailed Kind = "pull_failed"
	Cached     Kind = "cached"
	Imported   Kind = "imported"
)

type Source string

const (
	PodStatus          Source = "pod_status"
	PodLastTermination Source = "pod_last_termination"
	Kubelet            Source = "kubelet"
	NodeImportLog      Source = "node_import_log"
)

type Origin string

const (
	Unknown      Origin = "unknown"
	Registry     Origin = "registry"
	ManualImport Origin = "manual_import"
)

type Event struct {
	ID               string            `json:"id"`
	OccurredAt       time.Time         `json:"occurredAt"`
	LastObservedAt   *time.Time        `json:"lastObservedAt,omitempty"`
	ObservationCount int32             `json:"observationCount,omitempty"`
	ClusterID        string            `json:"clusterId"`
	Node             string            `json:"node"`
	Namespace        string            `json:"namespace,omitempty"`
	Pod              string            `json:"pod,omitempty"`
	PodUID           string            `json:"podUid,omitempty"`
	Container        string            `json:"container,omitempty"`
	ContainerID      string            `json:"containerId,omitempty"`
	RequestedImage   string            `json:"requestedImage,omitempty"`
	ReportedImage    string            `json:"reportedImage,omitempty"`
	ImageID          string            `json:"imageId,omitempty"`
	PullPolicy       corev1.PullPolicy `json:"pullPolicy,omitempty"`
	Kind             Kind              `json:"kind"`
	Source           Source            `json:"source"`
	Origin           Origin            `json:"origin"`
}
