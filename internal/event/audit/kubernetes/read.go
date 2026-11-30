package kubernetes

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	auditv1 "k8s.io/apiserver/pkg/apis/audit/v1"

	"cargowatch/internal/event/audit"
)

const maxWebhookEvents = 1000

func Read(input io.Reader, clusterID string) ([]audit.Event, error) {
	clusterID = strings.TrimSpace(clusterID)
	if clusterID == "" {
		return nil, errors.New("cluster ID is required")
	}

	decoder := json.NewDecoder(input)
	var list auditv1.EventList
	if err := decoder.Decode(&list); err != nil {
		return nil, fmt.Errorf("decode Kubernetes audit EventList: %w", err)
	}
	switch err := decoder.Decode(new(json.RawMessage)); err {
	case io.EOF:
	case nil:
		return nil, errors.New("expected a single Kubernetes audit EventList")
	default:
		return nil, fmt.Errorf("read end of audit EventList: %w", err)
	}
	if list.APIVersion != auditv1.SchemeGroupVersion.String() || list.Kind != "EventList" {
		return nil, errors.New("expected audit.k8s.io/v1 EventList")
	}
	if len(list.Items) > maxWebhookEvents {
		return nil, fmt.Errorf("batch exceeds %d audit events", maxWebhookEvents)
	}

	records := make([]audit.Event, 0, len(list.Items))
	for i, source := range list.Items {
		if source.APIVersion != "" && source.APIVersion != list.APIVersion ||
			source.Kind != "" && source.Kind != "Event" {
			return nil, fmt.Errorf("invalid audit event at index %d", i)
		}

		if source.AuditID == "" || source.RequestReceivedTimestamp.IsZero() || source.StageTimestamp.IsZero() {
			return nil, fmt.Errorf("audit event %d is missing an ID or timestamps", i)
		}
		switch source.Stage {
		case auditv1.StageRequestReceived:
			continue
		case auditv1.StageResponseStarted, auditv1.StageResponseComplete, auditv1.StagePanic:
		default:
			return nil, fmt.Errorf("unsupported audit stage at index %d", i)
		}

		records = append(records, accessEvent(source, clusterID))
	}
	return records, nil
}
