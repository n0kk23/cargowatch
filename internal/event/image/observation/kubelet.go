package observation

import (
	"strings"

	corev1 "k8s.io/api/core/v1"

	"cargowatch/internal/event/image"
)

func appendKubeletEvents(records []image.Event, clusterID string, pod *corev1.Pod, specs map[string]containerSpec, events []corev1.Event) []image.Event {
	for _, event := range events {
		ref := event.InvolvedObject
		if !isPodPullReference(event) {
			continue
		}
		if pod != nil && (ref.UID != pod.UID || ref.Namespace != pod.Namespace || ref.Name != pod.Name ||
			(event.Source.Host != "" && event.Source.Host != pod.Spec.NodeName)) {
			continue
		}
		kind, reportedImage := pullKind(event)
		group, field, ok := strings.Cut(ref.FieldPath, "{")
		container, closed := strings.CutSuffix(field, "}")
		if kind == "" || !ok || !closed || container == "" {
			continue
		}
		switch group {
		case "spec.containers", "spec.initContainers", "spec.ephemeralContainers":
		default:
			continue
		}
		occurred := event.EventTime.Time
		if occurred.IsZero() {
			occurred = event.FirstTimestamp.Time
		}
		if occurred.IsZero() {
			occurred = event.CreationTimestamp.Time
		}
		if occurred.IsZero() {
			continue
		}
		node := event.Source.Host
		if node == "" && pod != nil {
			node = pod.Spec.NodeName
		}

		record := image.Event{
			ID:               string(event.UID),
			OccurredAt:       occurred.UTC(),
			ClusterID:        clusterID,
			Node:             node,
			Namespace:        ref.Namespace,
			Pod:              ref.Name,
			PodUID:           string(ref.UID),
			Container:        container,
			ReportedImage:    reportedImage,
			Kind:             kind,
			Origin:           image.Unknown,
			Source:           image.Kubelet,
			ObservationCount: max(1, event.Count),
		}
		if kind == image.Pulled {
			record.Origin = image.Registry
		}
		last := event.LastTimestamp.Time
		if event.Series != nil {
			record.ObservationCount = max(record.ObservationCount, event.Series.Count)
			if event.Series.LastObservedTime.Time.After(last) {
				last = event.Series.LastObservedTime.Time
			}
		}
		if !last.IsZero() && !last.Before(occurred) {
			utc := last.UTC()
			record.LastObservedAt = &utc
		}
		if pod != nil && ref.ResourceVersion != "" && ref.ResourceVersion == pod.ResourceVersion {
			if spec, ok := specs[ref.FieldPath]; ok {
				record.RequestedImage, record.PullPolicy = spec.image, spec.policy
			}
		}
		records = append(records, record)
	}
	return records
}

func isPodPullReference(event corev1.Event) bool {
	ref := event.InvolvedObject
	return event.UID != "" && ref.Kind == "Pod" && ref.UID != "" && ref.Name != "" &&
		ref.Namespace != "" && ref.FieldPath != "" &&
		(event.Source.Component == "kubelet" || event.ReportingController == "kubelet")
}

// PullEvidence projects a kubelet event onto the fields used for image normalization.
func PullEvidence(event *corev1.Event) (corev1.Event, bool) {
	ref := event.InvolvedObject
	if !isPodPullReference(*event) {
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
			Kind:            ref.Kind,
			Namespace:       ref.Namespace,
			Name:            ref.Name,
			UID:             ref.UID,
			FieldPath:       ref.FieldPath,
			ResourceVersion: ref.ResourceVersion,
		},
		Reason:              event.Reason,
		Message:             message,
		Source:              event.Source,
		ReportingController: event.ReportingController,
		EventTime:           event.EventTime,
		FirstTimestamp:      event.FirstTimestamp,
		LastTimestamp:       event.LastTimestamp,
		Count:               event.Count,
		Series:              event.Series.DeepCopy(),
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
