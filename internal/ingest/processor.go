package ingest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"

	"cargowatch/internal/event"
	"cargowatch/internal/event/audit"
	"cargowatch/internal/event/audit/kubernetes"
	"cargowatch/internal/event/deployment"
	"cargowatch/internal/ingest/service"
)

type AuditIngester interface {
	Ingest(context.Context, event.Cluster, []audit.Event) error
}

type DeploymentIngester interface {
	Ingest(context.Context, event.Cluster, deployment.Transition) error
}

type Processor struct {
	audit       AuditIngester
	deployments DeploymentIngester
}

func NewProcessor(audit AuditIngester, deployments DeploymentIngester) *Processor {
	return &Processor{audit: audit, deployments: deployments}
}

func (p *Processor) Process(ctx context.Context, accepted service.AcceptedBatch) error {
	cluster := event.Cluster{ClusterID: accepted.ClusterID.String()}
	payload := bytes.NewReader(accepted.Batch.Payload)
	switch accepted.Batch.Source {
	case service.Audit:
		records, err := kubernetes.Read(payload)
		if err != nil {
			return fmt.Errorf("%w: %w", event.ErrInvalidPayload, err)
		}
		return p.audit.Ingest(ctx, cluster, records)
	case service.DeploymentChange:
		var change deployment.Transition
		decoder := json.NewDecoder(payload)
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&change); err != nil {
			return event.ErrInvalidPayload
		}
		var trailing json.RawMessage
		if err := decoder.Decode(&trailing); err != io.EOF {
			return event.ErrInvalidPayload
		}
		return p.deployments.Ingest(ctx, cluster, change)
	default:
		return event.ErrInvalidPayload
	}
}
