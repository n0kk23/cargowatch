package service

import (
	"context"
	"errors"
	"testing"
	"uuid"

	"cargowatch/internal/event"
	"cargowatch/internal/event/audit"
)

func TestIngestBindsRegisteredScope(t *testing.T) {
	store := &auditStore{}
	svc := New(store, event.StoreTimeouts{Read: event.DefaultReadTimeout, Write: event.DefaultWriteTimeout})
	clusterID := uuid.MustParse("00000000-0000-4000-8000-000000000001")
	events := []audit.Event{{AuditID: "request", ClusterID: "foreign"}}

	if err := svc.Ingest(t.Context(), clusterID, events); err != nil {
		t.Fatal(err)
	}
	if len(store.records) != 1 ||
		store.records[0].ClusterID != clusterID.String() || store.records[0].AuditID != events[0].AuditID {
		t.Fatalf("unexpected records %+v", store.records)
	}
	if events[0].ClusterID != "foreign" {
		t.Fatalf("input was modified: %+v", events)
	}
}

func TestIngestRequiresCluster(t *testing.T) {
	store := &auditStore{}
	err := New(store, event.StoreTimeouts{Read: event.DefaultReadTimeout, Write: event.DefaultWriteTimeout}).Ingest(t.Context(), uuid.Nil(), []audit.Event{{AuditID: "request"}})
	if !errors.Is(err, event.ErrInvalidPayload) || store.records != nil {
		t.Fatalf("zero cluster ID: got error %v and records %+v", err, store.records)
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
