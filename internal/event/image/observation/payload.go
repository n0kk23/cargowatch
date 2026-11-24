package observation

import corev1 "k8s.io/api/core/v1"

// Input carries a Pod snapshot and its kubelet events, or a successful
// image import recorded by a node operator or collector.
type Input struct {
	Pod    *corev1.Pod    `json:"pod,omitempty"`
	Events []corev1.Event `json:"events,omitempty"`
	Import *ImportRecord  `json:"import,omitempty"`
}
