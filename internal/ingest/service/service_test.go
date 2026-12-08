package service

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"

	"cargowatch/internal/testpayload"
)

func TestAcceptUsesRegisteredScope(t *testing.T) {
	agentID := uuid.MustParse("00000000-0000-0000-0000-000000000001")
	organizationID := uuid.MustParse("00000000-0000-0000-0000-000000000002")
	clusterID := uuid.MustParse("00000000-0000-0000-0000-000000000003")
	batch := Batch{ID: uuid.MustParse("00000000-0000-0000-0000-000000000004"), Payload: []byte(testpayload.Audit(t))}
	registry := agentLookup(func(_ context.Context, id uuid.UUID) (uuid.UUID, uuid.UUID, error) {
		if id != agentID {
			t.Errorf("lookup for agent %s, want %s", id, agentID)
		}
		return organizationID, clusterID, nil
	})
	publicationError := errors.New("no confirmation from broker")
	for _, wantErr := range []error{nil, publicationError} {
		calls := 0
		broker := publication(func(_ context.Context, accepted AcceptedBatch) (bool, error) {
			calls++
			if accepted.OrganizationID != organizationID || accepted.ClusterID != clusterID ||
				accepted.Batch.ID != batch.ID || string(accepted.Batch.Payload) != string(batch.Payload) {
				t.Errorf("unexpected accepted batch: %+v", accepted)
			}
			return true, wantErr
		})
		duplicate, err := New(registry, broker).Accept(t.Context(), agentID, batch)
		if calls != 1 || duplicate != (wantErr == nil) || !errors.Is(err, wantErr) ||
			(wantErr != nil && !errors.Is(err, ErrBatchUnconfirmed)) {
			t.Errorf("got %d publications, duplicate=%v and error %v for broker error %v", calls, duplicate, err, wantErr)
		}
	}
}

func TestAcceptRejectsAgentWithoutActiveScope(t *testing.T) {
	agentID := uuid.MustParse("00000000-0000-0000-0000-000000000001")
	batch := Batch{ID: uuid.MustParse("00000000-0000-0000-0000-000000000004"), Payload: []byte(testpayload.Audit(t))}
	registry := agentLookup(func(context.Context, uuid.UUID) (uuid.UUID, uuid.UUID, error) {
		return uuid.Nil, uuid.Nil, nil
	})
	broker := publication(func(context.Context, AcceptedBatch) (bool, error) {
		t.Fatal("attempted publication without an active agent scope")
		return false, nil
	})
	if _, err := New(registry, broker).Accept(t.Context(), agentID, batch); !errors.Is(err, ErrAgentUnavailable) {
		t.Fatalf("got %v, want %v", err, ErrAgentUnavailable)
	}
}

type agentLookup func(context.Context, uuid.UUID) (uuid.UUID, uuid.UUID, error)

func (f agentLookup) FindEnabledAgentScope(ctx context.Context, id uuid.UUID) (uuid.UUID, uuid.UUID, error) {
	return f(ctx, id)
}

type publication func(context.Context, AcceptedBatch) (bool, error)

func (f publication) Publish(ctx context.Context, batch AcceptedBatch) (bool, error) {
	return f(ctx, batch)
}
