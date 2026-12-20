package service

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"
	"uuid"

	"cargowatch/internal/event"
	"cargowatch/internal/event/alert"
	"cargowatch/internal/event/incident"
)

const (
	maxTitleRunes = 200  // Unicode characters in a title or search term
	maxNoteRunes  = 4096 // Unicode characters per note or resolution
)

type Store interface {
	ListIncidents(context.Context, incident.Query) ([]incident.Summary, error)
	GetIncident(context.Context, incident.Scope, uuid.UUID) (incident.Record, error)
	SaveIncident(context.Context, incident.Summary, uuid.UUID, incident.Change) error
	IncidentAlerts(context.Context, incident.Scope, []alert.Key) ([]alert.Event, error)
}

type Evidence interface {
	Enrich(context.Context, string, string, []alert.Event) error
}

type Service struct {
	store     Store
	evidence  Evidence
	timeouts  event.StoreTimeouts
	maxAlerts int
	now       func() time.Time
}

func New(store Store, evidence Evidence, timeouts event.StoreTimeouts, maxAlerts int) *Service {
	return &Service{
		store:     store,
		evidence:  evidence,
		timeouts:  timeouts,
		maxAlerts: maxAlerts,
		now:       time.Now,
	}
}

func validAssignee(id string) bool {
	if id == "" {
		return true
	}
	parsed, err := uuid.Parse(id)
	return err == nil && parsed != uuid.Nil() && parsed.String() == id
}

func (s *Service) List(ctx context.Context, q incident.Query) (event.Page[incident.Summary, incident.Key], error) {
	var empty event.Page[incident.Summary, incident.Key]
	if q.Status != "" && !q.Status.Valid() || q.Severity != "" && !q.Severity.Valid() || !validAssignee(q.Assignee) ||
		utf8.RuneCountInString(q.Search) > maxTitleRunes || q.After != nil && (q.After.ID == uuid.Nil() || q.After.UpdatedUS <= 0) {
		return empty, incident.Invalid("invalid incident parameters")
	}

	ctx, cancel := context.WithTimeout(ctx, s.timeouts.Read)
	defer cancel()
	q.Limit++
	records, err := s.store.ListIncidents(ctx, q)
	if err != nil {
		return empty, err
	}
	return event.PageFrom(records, q.Limit-1, incident.Summary.CursorKey), nil
}

func linked(history []incident.Change) []alert.ID {
	var ids []alert.ID
	for _, change := range history {
		ids = append(ids, change.Add...)
		for _, removed := range change.Remove {
			ids = slices.DeleteFunc(ids, func(id alert.ID) bool { return id == removed })
		}
	}
	return ids
}

func (s *Service) lookup(ctx context.Context, scope incident.Scope, ids []alert.ID) ([]alert.Event, error) {
	keys := make([]alert.Key, len(ids))
	for i, id := range ids {
		key, err := id.Key()
		if err != nil {
			return nil, incident.Invalid("invalid alert ID")
		}
		keys[i] = key
	}
	return s.store.IncidentAlerts(ctx, scope, keys)
}

func (s *Service) Get(ctx context.Context, scope incident.Scope, id uuid.UUID) (incident.Investigation, error) {
	var result incident.Investigation
	ctx, cancel := context.WithTimeout(ctx, s.timeouts.Read)
	defer cancel()
	record, err := s.store.GetIncident(ctx, scope, id)
	if err != nil {
		return result, err
	}
	result.Record = record
	if record.Status == incident.Resolved {
		for _, change := range slices.Backward(record.History) {
			if change.Resolution != "" {
				result.Resolution = change.Resolution
				break
			}
		}
	}

	// A cluster-wide reader may omit namespace. Resolve evidence only in the original scope.
	ids := linked(record.History)
	if len(ids) == 0 {
		result.Alerts = []alert.Event{}
		return result, nil
	}

	records, err := s.lookup(ctx, record.Scope, ids)
	if err != nil {
		return result, err
	}
	if err := s.evidence.Enrich(ctx, record.ClusterID.String(), record.Namespace, records); err != nil {
		return result, err
	}
	result.Alerts = records
	found := make(map[alert.ID]bool, len(records))
	for _, r := range records {
		found[r.ID] = true
	}
	for _, key := range ids {
		if !found[key] {
			result.Missing = append(result.Missing, key)
		}
	}
	return result, nil
}

func (s *Service) Create(ctx context.Context, scope incident.Scope, edit incident.Edit, actor *uuid.UUID) (incident.Summary, error) {
	if strings.TrimSpace(edit.Title) == "" || edit.Status != "" && edit.Status != incident.Open {
		return incident.Summary{}, incident.Invalid("new incidents require a title and open status")
	}
	edit.Status = incident.Open
	if edit.Severity == "" {
		edit.Severity = incident.Medium
	}
	record := incident.Record{Summary: incident.Summary{Scope: scope, ID: uuid.NewV4()}}
	ctx, cancel := context.WithTimeout(ctx, s.timeouts.Write)
	defer cancel()
	return s.save(ctx, record, edit, actor)
}

func (s *Service) Update(ctx context.Context, scope incident.Scope, id, expected uuid.UUID, edit incident.Edit, actor *uuid.UUID) (incident.Summary, error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeouts.Write)
	defer cancel()
	record, err := s.store.GetIncident(ctx, scope, id)
	if err != nil {
		return incident.Summary{}, err
	}
	if record.Revision != expected {
		return incident.Summary{}, incident.ErrConflict
	}
	return s.save(ctx, record, edit, actor)
}

func (s *Service) save(ctx context.Context, record incident.Record, edit incident.Edit, actor *uuid.UUID) (incident.Summary, error) {
	var empty incident.Summary
	next, err := apply(record, &edit, s.maxAlerts)
	if err != nil {
		return empty, err
	}
	if len(edit.Add) > 0 {
		records, err := s.lookup(ctx, next.Scope, edit.Add)
		if err != nil {
			return empty, err
		}
		if len(records) != len(edit.Add) {
			return empty, incident.ErrEvidence
		}
	}

	next.Revision = uuid.NewV4()
	next.UpdatedAt = s.now().UTC().Truncate(time.Microsecond)
	if !next.UpdatedAt.After(record.UpdatedAt) {
		next.UpdatedAt = record.UpdatedAt.Add(time.Microsecond)
	}
	if next.CreatedAt.IsZero() {
		next.CreatedAt = next.UpdatedAt
	}
	change := incident.Change{
		Edit:     edit,
		At:       next.UpdatedAt,
		Actor:    actor,
		Revision: next.Revision,
	}
	if err := s.store.SaveIncident(ctx, next, record.Revision, change); err != nil {
		return empty, err
	}
	return next, nil
}

func apply(record incident.Record, edit *incident.Edit, maxAlerts int) (incident.Summary, error) {
	next := record.Summary
	edit.Title = strings.TrimSpace(edit.Title)
	edit.Note = strings.TrimSpace(edit.Note)
	edit.Resolution = strings.TrimSpace(edit.Resolution)
	switch {
	case utf8.RuneCountInString(edit.Title) > maxTitleRunes:
		return next, incident.Invalid(fmt.Sprintf("title exceeds %d characters", maxTitleRunes))
	case utf8.RuneCountInString(edit.Note) > maxNoteRunes || utf8.RuneCountInString(edit.Resolution) > maxNoteRunes:
		return next, incident.Invalid(fmt.Sprintf("note or resolution exceeds %d characters", maxNoteRunes))
	case edit.Severity != "" && !edit.Severity.Valid():
		return next, incident.Invalid("invalid severity")
	case edit.Status != "" && !edit.Status.Valid():
		return next, incident.Invalid("invalid status")
	case edit.Assignee != nil && !validAssignee(*edit.Assignee):
		return next, incident.Invalid("assignee must be a user UUID or empty")
	case next.Status == incident.Resolved && (edit.Status != incident.Investigating || edit.Note == ""):
		return next, incident.Invalid("reopen with investigating status and a note")
	case (edit.Status == incident.Resolved) != (edit.Resolution != ""):
		return next, incident.Invalid("resolution is required exactly when closing an incident")
	case next.Status == incident.Investigating && edit.Status == incident.Open:
		return next, incident.Invalid("an investigation cannot return to open")
	}

	if edit.Title != "" {
		next.Title = edit.Title
	}
	if edit.Severity != "" {
		next.Severity = edit.Severity
	}
	if edit.Status != "" {
		next.Status = edit.Status
	}
	if edit.Assignee != nil {
		next.Assignee = *edit.Assignee
	}

	ids := linked(record.History)
	seen := make(map[alert.ID]bool, len(ids))
	for _, id := range ids {
		seen[id] = true
	}
	for _, id := range edit.Add {
		if seen[id] {
			return next, incident.Invalid("alert already linked")
		}
		seen[id] = true
	}
	for _, id := range edit.Remove {
		if !seen[id] || slices.Contains(edit.Add, id) {
			return next, incident.Invalid("only previously linked alerts can be removed")
		}
		delete(seen, id)
	}
	next.AlertCount = len(seen)
	// Lowering a deployment limit must not prevent closing or shrinking existing incidents.
	if next.AlertCount > maxAlerts && next.AlertCount > record.AlertCount {
		return next, incident.Invalid(fmt.Sprintf("incident limit is %d alerts", maxAlerts))
	}
	if next == record.Summary && edit.Note == "" && len(edit.Add) == 0 && len(edit.Remove) == 0 {
		return next, incident.Invalid("no changes supplied")
	}
	return next, nil
}
