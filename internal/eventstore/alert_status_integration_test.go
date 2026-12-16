//go:build integration

package eventstore_test

import (
	"context"
	"errors"
	"testing"
	"uuid"

	"cargowatch/internal/detection"
	"cargowatch/internal/event/alert"
	"cargowatch/internal/eventstore"
)

func checkAlertStatuses(t *testing.T, ctx context.Context, store, peer *eventstore.ClickHouse, clusterID uuid.UUID) {
	t.Helper()
	key := alert.Key{Source: detection.Hubble, RuleID: "drop", EventKey: "example"}
	digest := key.ID().Digest()
	actor := uuid.MustParse("00000000-0000-0000-0000-000000000201")
	otherActor := uuid.MustParse("00000000-0000-0000-0000-000000000202")
	if _, err := store.SetAlertStatus(ctx, clusterID, digest, alert.Resolved, &actor); !errors.Is(err, alert.ErrStatusConflict) {
		t.Fatalf("resolve before acknowledgement: %v", err)
	}
	ack, err := store.SetAlertStatus(ctx, clusterID, digest, alert.Acknowledged, &actor)
	if err != nil || ack.Status != alert.Acknowledged || ack.StatusChangedAt == nil || ack.StatusChangedBy == nil || *ack.StatusChangedBy != actor {
		t.Fatalf("acknowledge: %+v, error = %v", ack, err)
	}
	retry, err := peer.SetAlertStatus(ctx, clusterID, digest, alert.Acknowledged, &otherActor)
	if err != nil || retry.StatusChangedAt == nil || !retry.StatusChangedAt.Equal(*ack.StatusChangedAt) ||
		retry.StatusChangedBy == nil || *retry.StatusChangedBy != actor {
		t.Fatalf("acknowledgement retry: %+v, error = %v", retry, err)
	}
	resolved, err := peer.SetAlertStatus(ctx, clusterID, digest, alert.Resolved, &otherActor)
	if err != nil || resolved.Status != alert.Resolved || resolved.StatusChangedAt == nil ||
		resolved.StatusChangedBy == nil || *resolved.StatusChangedBy != otherActor {
		t.Fatalf("resolve: %+v, error = %v", resolved, err)
	}
	if _, err := store.SetAlertStatus(ctx, clusterID, digest, alert.Acknowledged, &actor); !errors.Is(err, alert.ErrStatusConflict) {
		t.Fatalf("acknowledge resolved alert: %v", err)
	}

	states, err := store.ListAlertStatuses(ctx, clusterID, []string{digest})
	if err != nil || len(states) != 1 || states[digest].Status != alert.Resolved {
		t.Fatalf("cluster alert states: %+v, error = %v", states, err)
	}
	foreign := uuid.MustParse("00000000-0000-0000-0000-000000000203")
	states, err = store.ListAlertStatuses(ctx, foreign, []string{digest})
	if err != nil || len(states) != 0 {
		t.Fatalf("foreign alert states: %+v, error = %v", states, err)
	}
}
