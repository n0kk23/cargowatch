package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"
	"uuid"

	"go.uber.org/zap"

	"cargowatch/internal/event"
	"cargowatch/internal/event/audit/kubernetes"
	"cargowatch/internal/event/deployment"
	"cargowatch/internal/ingest/service"
	ingestv1 "cargowatch/internal/ingest/v1"
	"cargowatch/internal/ingest/wire"
)

func TestProcessDeploymentBatch(t *testing.T) {
	t.Parallel()

	at := time.Date(2026, time.December, 9, 10, 0, 0, 0, time.UTC)
	change := deployment.Transition{
		Namespace:          "default",
		Deployment:         "example",
		DeploymentUID:      "deployment-uid",
		CreatedAt:          at,
		ObservedAt:         at.Add(time.Second),
		PreviousGeneration: 1,
		Generation:         2,
		Changes:            []deployment.Change{{Container: "app", Field: deployment.Env, Variable: "MODE", Kind: deployment.Modified}},
	}
	payload, err := json.Marshal(change)
	if err != nil {
		t.Fatal(err)
	}

	cluster := uuid.MustParse("00000000-0000-0000-0002-000000000001")
	batch := &ingestv1.Batch{
		Id:      "00000000-0000-0000-0003-000000000001",
		Source:  ingestv1.Source_SOURCE_KUBERNETES_DEPLOYMENT_CHANGE,
		Payload: payload,
	}
	decoded, err := wire.DecodeBatch(batch)
	if err != nil {
		t.Fatal(err)
	}
	envelope := wire.EncodeAcceptedBatch(service.AcceptedBatch{ClusterID: cluster, Batch: decoded})
	accepted, err := wire.DecodeAcceptedBatch(envelope)
	if err != nil {
		t.Fatal(err)
	}

	target := &deploymentRecorder{}
	processor := NewProcessor(nil, kubernetes.Reader{}, target, nil, nil, nil, nil, nil, nil, nil, zap.NewNop())
	if err := processor.Process(t.Context(), accepted); err != nil {
		t.Fatal(err)
	}
	if target.calls != 1 || target.clusterID != cluster ||
		target.change.DeploymentUID != change.DeploymentUID || target.change.Generation != change.Generation ||
		len(target.change.Changes) != 1 || target.change.Changes[0].Variable != "MODE" {
		t.Fatalf("unexpected Deployment delivery: %+v", target)
	}

	accepted.Batch.Payload = append(payload, []byte(` {"clusterId":"untrusted"}`)...)
	if err := processor.Process(t.Context(), accepted); !errors.Is(err, event.ErrInvalidPayload) {
		t.Fatalf("trailing object: got %v, want invalid payload", err)
	}
	if target.calls != 1 {
		t.Fatal("invalid payload reached the Deployment ingester")
	}
}

type deploymentRecorder struct {
	calls     int
	clusterID uuid.UUID
	change    deployment.Transition
}

func (r *deploymentRecorder) Ingest(_ context.Context, clusterID uuid.UUID, change deployment.Transition) error {
	r.calls++
	r.clusterID = clusterID
	r.change = change
	return nil
}
