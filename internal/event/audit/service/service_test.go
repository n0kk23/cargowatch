package service

import (
	"context"
	"errors"
	"testing"

	"cargowatch/internal/event"
	"cargowatch/internal/event/audit"
)

func TestIngestBindsRegisteredScope(t *testing.T) {
	store := &auditStore{}
	svc := New(store)
	cluster := event.Cluster{ClusterID: "registered"}
	events := []audit.Event{{AuditID: "request", ClusterID: "foreign"}}

	if err := svc.Ingest(t.Context(), cluster, events); err != nil {
		t.Fatal(err)
	}
	if len(store.records) != 1 ||
		store.records[0].ClusterID != cluster.ClusterID || store.records[0].AuditID != events[0].AuditID {
		t.Fatalf("unexpected records %+v", store.records)
	}
	if events[0].ClusterID != "foreign" {
		t.Fatalf("input was modified: %+v", events)
	}
}

func TestIngestRequiresCluster(t *testing.T) {
	for _, cluster := range []event.Cluster{{}, {ClusterID: " "}} {
		store := &auditStore{}
		err := New(store).Ingest(t.Context(), cluster, []audit.Event{{AuditID: "request"}})
		if !errors.Is(err, event.ErrInvalidPayload) || store.records != nil {
			t.Fatalf("scope %+v: got error %v and records %+v", cluster, err, store.records)
		}
	}
}

type auditStore struct {
	records []audit.Event
}

func (s *auditStore) InsertAudit(_ context.Context, records []audit.Event) error {
	s.records = records
	return nil
}

func (*auditStore) ListAudit(context.Context, audit.Query) ([]audit.Event, error) {
	return nil, nil
}
