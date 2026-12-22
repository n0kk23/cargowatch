package service

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"uuid"

	"cargowatch/internal/detection"
	"cargowatch/internal/event"
	"cargowatch/internal/event/alert"
	"cargowatch/internal/event/audit"
	"cargowatch/internal/event/flow"
	"cargowatch/internal/event/podsecurity"
	"cargowatch/internal/event/process"
)

type Store interface {
	ListAlerts(context.Context, alert.Query) ([]alert.Event, error)
	FindAuditEvents(context.Context, string, []audit.Key) ([]audit.Event, error)
	FindRuntimeEvents(context.Context, string, []process.Key) ([]process.Event, error)
	FindFlowEvents(context.Context, string, []flow.Key) ([]flow.Event, error)
	FindPodSecurityEvents(context.Context, string, []podsecurity.Key) ([]podsecurity.Event, error)
	AlertExists(context.Context, string, string, alert.Key) (bool, error)
}

type StatusStore interface {
	ListAlertStatuses(context.Context, uuid.UUID, []string) (map[string]alert.State, error)
	SetAlertStatus(context.Context, uuid.UUID, string, alert.Status, *uuid.UUID) (alert.State, error)
}

type Service struct {
	store           Store
	statuses        StatusStore
	statusScanLimit int
	timeouts        event.StoreTimeouts
}

func New(store Store, statuses StatusStore, statusScanLimit int, timeouts event.StoreTimeouts) *Service {
	return &Service{
		store:           store,
		statuses:        statuses,
		statusScanLimit: statusScanLimit,
		timeouts:        timeouts,
	}
}

func (s *Service) List(ctx context.Context, query alert.Query) (event.Page[alert.Event, alert.Key], error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeouts.Read)
	defer cancel()

	limit := query.Limit
	if query.Status != "" {
		query.Limit = max(limit, s.statusScanLimit)
	}
	scanLimit := query.Limit
	query.Limit++
	records, err := s.store.ListAlerts(ctx, query)
	if err != nil {
		return event.Page[alert.Event, alert.Key]{}, err
	}
	scanned := event.PageFrom(records, scanLimit, alert.Event.CursorKey)
	if err := s.attachStatuses(ctx, query.ClusterID, scanned.Items); err != nil {
		return event.Page[alert.Event, alert.Key]{}, err
	}
	items := scanned.Items
	if query.Status != "" {
		items = slices.DeleteFunc(items, func(record alert.Event) bool { return record.Status != query.Status })
	}

	// Sparse filters can leave an empty page. Continue after the last inspected
	// alert unless matching records still remain in the current scan.
	page := event.PageFrom(items, limit, alert.Event.CursorKey)
	if page.Next == nil {
		page.Next = scanned.Next
	}

	if err := s.attachEvidence(ctx, query.ClusterID.String(), query.Namespace, page.Items); err != nil {
		return event.Page[alert.Event, alert.Key]{}, err
	}
	return page, nil
}

// Enrich attaches the same live evidence and status as the alert feed to an exact set of alerts.
func (s *Service) Enrich(ctx context.Context, clusterID uuid.UUID, namespace string, records []alert.Event) error {
	if err := s.attachStatuses(ctx, clusterID, records); err != nil {
		return err
	}
	return s.attachEvidence(ctx, clusterID.String(), namespace, records)
}

func (s *Service) attachEvidence(ctx context.Context, clusterID, namespace string, records []alert.Event) error {
	positions := make(map[audit.Key][]int)
	var keys []audit.Key
	for i := range records {
		record := &records[i]
		switch record.RuleID {
		case detection.AcceptedPodExecRule:
			record.Title = "Kubernetes accepted a pod exec request"
		case detection.PodExecProcessRule:
			record.Title = "Container processes observed near a pod exec request"
		case detection.DeniedAuthorizationRule:
			record.Title = "Kubernetes denied API access"
		case detection.ClusterAdminBindingRule:
			record.Title = "Kubernetes wrote a binding to cluster-admin"
		default:
			record.Title = record.RuleID
		}
		if record.Source != detection.KubernetesAudit {
			continue
		}

		var key audit.Key
		if err := json.Unmarshal([]byte(record.EventKey), &key); err != nil || key.AuditID == "" || key.Stage == "" ||
			key.ClusterID != clusterID {
			continue
		}
		record.AuditID = key.AuditID
		if _, exists := positions[key]; !exists {
			keys = append(keys, key)
		}
		positions[key] = append(positions[key], i)
	}
	if err := s.attachProcesses(ctx, clusterID, namespace, records); err != nil {
		return err
	}
	if err := s.attachFlows(ctx, clusterID, namespace, records); err != nil {
		return err
	}
	if err := s.attachPodSecurity(ctx, clusterID, namespace, records); err != nil {
		return err
	}
	if len(keys) == 0 {
		return nil
	}

	// Match the stored Audit stage because the decision can change across stages.
	references, err := s.store.FindAuditEvents(ctx, clusterID, keys)
	if err != nil {
		return err
	}
	for i := range references {
		record := &references[i]
		if namespace != "" && (record.Target == nil || record.Target.Namespace != namespace) {
			continue
		}
		for _, position := range positions[record.CursorKey()] {
			item := &records[position]
			item.Audit = record
			if item.RuleID == detection.AcceptedPodExecRule || item.RuleID == detection.PodExecProcessRule {
				item.Summary = podExecSummary(record)
			}
		}
	}
	return nil
}

func (s *Service) attachProcesses(ctx context.Context, clusterID, namespace string, records []alert.Event) error {
	positions := make(map[process.Key][]int)
	var keys []process.Key
	for i, record := range records {
		if record.Source != detection.Tetragon {
			continue
		}
		var key process.Key
		if err := json.Unmarshal([]byte(record.EventKey), &key); err != nil || key.ClusterID != clusterID || key.ExecID == "" || !key.Type.Valid() {
			continue
		}
		if _, exists := positions[key]; !exists {
			keys = append(keys, key)
		}
		positions[key] = append(positions[key], i)
	}
	if len(keys) == 0 {
		return nil
	}

	processes, err := s.store.FindRuntimeEvents(ctx, clusterID, keys)
	if err != nil {
		return err
	}
	for i := range processes {
		record := &processes[i]
		if namespace != "" && record.Namespace != namespace {
			continue
		}
		for _, position := range positions[record.CursorKey()] {
			records[position].Process = record
		}
	}
	return nil
}

func (s *Service) attachFlows(ctx context.Context, clusterID, namespace string, records []alert.Event) error {
	positions := make(map[flow.Key][]int)
	var keys []flow.Key
	for i, record := range records {
		if record.Source != detection.Hubble {
			continue
		}
		var key flow.Key
		if err := json.Unmarshal([]byte(record.EventKey), &key); err != nil || key.ClusterID != clusterID || key.ID == "" {
			continue
		}
		if _, exists := positions[key]; !exists {
			keys = append(keys, key)
		}
		positions[key] = append(positions[key], i)
	}
	if len(keys) == 0 {
		return nil
	}

	flows, err := s.store.FindFlowEvents(ctx, clusterID, keys)
	if err != nil {
		return err
	}
	for i := range flows {
		record := &flows[i]
		if namespace != "" && (record.Source.Namespace != namespace || record.Destination.Namespace != namespace) {
			continue
		}
		for _, position := range positions[record.CursorKey()] {
			records[position].Flow = record
		}
	}
	return nil
}

func (s *Service) attachPodSecurity(ctx context.Context, clusterID, namespace string, records []alert.Event) error {
	positions := make(map[podsecurity.Key][]int)
	var keys []podsecurity.Key
	for i, record := range records {
		if record.Source != detection.PodSecurity {
			continue
		}
		var key podsecurity.Key
		if err := json.Unmarshal([]byte(record.EventKey), &key); err != nil || key.ID == uuid.Nil() {
			continue
		}
		if _, exists := positions[key]; !exists {
			keys = append(keys, key)
		}
		positions[key] = append(positions[key], i)
	}
	if len(keys) == 0 {
		return nil
	}

	observations, err := s.store.FindPodSecurityEvents(ctx, clusterID, keys)
	if err != nil {
		return err
	}
	for i := range observations {
		record := &observations[i]
		if namespace != "" && record.Namespace != namespace {
			continue
		}
		for _, position := range positions[record.CursorKey()] {
			records[position].PodSecurity = record
		}
	}
	return nil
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
