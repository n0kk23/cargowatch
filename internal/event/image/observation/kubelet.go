package observation

import (
	"strings"

	corev1 "k8s.io/api/core/v1"

	"cargowatch/internal/event/image"
)

func appendKubeletEvents(records []image.Event, base image.Event, specs map[string]containerSpec, events []corev1.Event) []image.Event {
	for _, event := range events {
		spec, ok := specs[event.InvolvedObject.FieldPath]
		if !ok || event.UID == "" || event.InvolvedObject.Kind != "Pod" ||
			string(event.InvolvedObject.UID) != base.PodUID || event.InvolvedObject.Namespace != base.Namespace ||
			(event.Source.Component != "kubelet" && event.ReportingController != "kubelet") ||
			(event.Source.Host != "" && event.Source.Host != base.Node) {
			continue
		}

		record, ok := kubeletEvidence(base, spec, event)
		if ok {
			records = append(records, record)
		}
	}
	return records
}

func kubeletEvidence(record image.Event, spec containerSpec, event corev1.Event) (image.Event, bool) {
	kind, reportedImage := pullKind(event)
	if kind == "" {
		return image.Event{}, false
	}
	record.Kind = kind
	if kind == image.Pulled {
		record.Origin = image.Registry
	}

	occurred := event.EventTime.Time
	if occurred.IsZero() {
		occurred = event.FirstTimestamp.Time
	}
	if occurred.IsZero() {
		occurred = event.CreationTimestamp.Time
	}
	if occurred.IsZero() {
		return image.Event{}, false
	}

	record.ID, record.OccurredAt = string(event.UID), occurred.UTC()
	record.Container, record.RequestedImage, record.ReportedImage = spec.name, spec.image, reportedImage
	record.PullPolicy, record.Source = spec.policy, image.Kubelet
	return record, true
}

// PullEvidence projects a kubelet event onto the fields used for image normalization.
func PullEvidence(event *corev1.Event) (corev1.Event, bool) {
	ref := event.InvolvedObject
	if event.UID == "" || ref.Kind != "Pod" || ref.UID == "" || ref.Name == "" ||
		ref.Namespace == "" || ref.FieldPath == "" ||
		(event.Source.Component != "kubelet" && event.ReportingController != "kubelet") {
		return corev1.Event{}, false
	}
	kind, imageName := pullKind(*event)
	var message string
	switch kind {
	case image.Pulled:
		message = "Successfully pulled image \"" + imageName + "\""
	case image.Cached:
		message = "Container image \"" + imageName + "\" already present on machine"
	case image.PullFailed:
		message = "Failed to pull image \"" + imageName + "\""
	default:
		return corev1.Event{}, false
	}

	evidence := corev1.Event{
		InvolvedObject: corev1.ObjectReference{
			Kind:      ref.Kind,
			Namespace: ref.Namespace,
			Name:      ref.Name,
			UID:       ref.UID,
			FieldPath: ref.FieldPath,
		},
		Reason:              event.Reason,
		Message:             message,
		Source:              event.Source,
		ReportingController: event.ReportingController,
		EventTime:           event.EventTime,
		FirstTimestamp:      event.FirstTimestamp,
	}
	evidence.UID, evidence.CreationTimestamp = event.UID, event.CreationTimestamp
	return evidence, true
}

func pullKind(event corev1.Event) (image.Kind, string) {
	prefix, remainder, ok := strings.Cut(event.Message, "\"")
	reportedImage, suffix, closed := strings.Cut(remainder, "\"")
	if !ok || !closed || reportedImage == "" {
		return "", ""
	}

	switch {
	case event.Reason == "Pulled" && prefix == "Successfully pulled image ":
		return image.Pulled, reportedImage
	case event.Reason == "Pulled" && prefix == "Container image " && strings.HasPrefix(suffix, " already present on machine"):
		return image.Cached, reportedImage
	case event.Reason == "Failed" && prefix == "Failed to pull image ":
		return image.PullFailed, reportedImage
	default:
		return "", ""
	}
}
