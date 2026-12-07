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
	cluster := event.Cluster{OrganizationID: "org", ClusterID: "registered"}
	events := []audit.Event{{AuditID: "request", ClusterID: "foreign"}}

	if err := svc.Ingest(t.Context(), cluster, events); err != nil {
		t.Fatal(err)
	}
	if store.organizationID != cluster.OrganizationID || len(store.records) != 1 ||
		store.records[0].ClusterID != cluster.ClusterID || store.records[0].AuditID != events[0].AuditID {
		t.Fatalf("unexpected organization %q and records %+v", store.organizationID, store.records)
	}
	if events[0].ClusterID != "foreign" {
		t.Fatalf("input was modified: %+v", events)
	}
}

func TestIngestRequiresOrganizationAndCluster(t *testing.T) {
	for _, cluster := range []event.Cluster{{OrganizationID: "org"}, {ClusterID: "registered"}} {
		store := &auditStore{}
		err := New(store).Ingest(t.Context(), cluster, []audit.Event{{AuditID: "request"}})
		if !errors.Is(err, event.ErrInvalidPayload) || store.records != nil {
			t.Fatalf("scope %+v: got error %v and records %+v", cluster, err, store.records)
		}
	}
}

type auditStore struct {
	organizationID string
	records        []audit.Event
}

func (s *auditStore) InsertAudit(_ context.Context, organizationID string, records []audit.Event) error {
	s.organizationID = organizationID
	s.records = records
	return nil
}

func (*auditStore) ListAudit(context.Context, audit.Query) ([]audit.Event, error) {
	return nil, nil
}
