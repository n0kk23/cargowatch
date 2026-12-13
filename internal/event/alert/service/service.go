package service

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"cargowatch/internal/detection"
	"cargowatch/internal/event"
	"cargowatch/internal/event/alert"
	"cargowatch/internal/event/audit"
)

type Store interface {
	ListAlerts(context.Context, alert.Query) ([]alert.Event, error)
	FindAuditEvents(context.Context, string, []audit.Key) ([]audit.Event, error)
}

type Service struct {
	store Store
}

func New(store Store) *Service {
	return &Service{store: store}
}

func (s *Service) List(ctx context.Context, query alert.Query) (event.Page[alert.Event, alert.Key], error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	limit := query.Limit
	query.Limit++
	records, err := s.store.ListAlerts(ctx, query)
	if err != nil {
		return event.Page[alert.Event, alert.Key]{}, err
	}
	page := event.PageFrom(records, limit, alert.Event.CursorKey)
	positions := make(map[audit.Key][]int)
	var keys []audit.Key
	for i := range page.Items {
		record := &page.Items[i]
		switch record.RuleID {
		case detection.AcceptedPodExecRule:
			record.Title = "Kubernetes accepted a pod exec request"
		case detection.PodExecProcessRule:
			record.Title = "Container processes observed near a pod exec request"
		default:
			record.Title = record.RuleID
		}
		if record.Source != detection.KubernetesAudit {
			continue
		}

		var key audit.Key
		if err := json.Unmarshal([]byte(record.EventKey), &key); err != nil || key.AuditID == "" || key.Stage == "" ||
			(key.ClusterID != "" && key.ClusterID != query.ClusterID) {
			continue
		}
		record.AuditID = key.AuditID
		key.ClusterID = query.ClusterID
		if _, exists := positions[key]; !exists {
			keys = append(keys, key)
		}
		positions[key] = append(positions[key], i)
	}
	if len(keys) == 0 {
		return page, nil
	}

	// Match the exact stored Audit stage. Both exec rules can reference the same record.
	references, err := s.store.FindAuditEvents(ctx, query.ClusterID, keys)
	if err != nil {
		return event.Page[alert.Event, alert.Key]{}, err
	}
	for i := range references {
		record := &references[i]
		for _, position := range positions[record.CursorKey()] {
			item := &page.Items[position]
			item.Audit = record
			if item.RuleID == detection.AcceptedPodExecRule || item.RuleID == detection.PodExecProcessRule {
				item.Summary = podExecSummary(record)
			}
		}
	}
	return page, nil
}

func podExecSummary(record *audit.Event) string {
	var text strings.Builder
	if record.Actor.Username == "" {
		text.WriteString("An unidentified caller")
	} else {
		text.WriteString(record.Actor.Username)
	}
	if user := record.Impersonated; user != nil && user.Username != "" {
		text.WriteString(" acting as ")
		text.WriteString(user.Username)
	}
	text.WriteString(" requested execution in ")
	if target := record.Target; target == nil || target.Name == "" {
		text.WriteString("an unnamed pod")
	} else {
		if target.Namespace != "" {
			text.WriteString(target.Namespace)
			text.WriteByte('/')
		}
		text.WriteString(target.Name)
	}
	if record.ExecContainer != "" {
		text.WriteString(", container ")
		text.WriteString(record.ExecContainer)
	}
	text.WriteByte('.')
	return text.String()
}
