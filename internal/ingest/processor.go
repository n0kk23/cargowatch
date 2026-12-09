package ingest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"

	"go.uber.org/zap"

	"cargowatch/internal/event"
	"cargowatch/internal/event/audit"
	"cargowatch/internal/event/audit/kubernetes"
	"cargowatch/internal/event/deployment"
	"cargowatch/internal/event/process"
	"cargowatch/internal/event/process/tetragon"
	"cargowatch/internal/ingest/service"
)

type AuditIngester interface {
	Ingest(context.Context, event.Cluster, []audit.Event) error
}

type DeploymentIngester interface {
	Ingest(context.Context, event.Cluster, deployment.Transition) error
}

type ProcessIngester interface {
	Ingest(context.Context, event.Cluster, []process.Event) error
}

type Processor struct {
	audit       AuditIngester
	deployments DeploymentIngester
	processes   ProcessIngester
	logger      *zap.Logger
}

func NewProcessor(audit AuditIngester, deployments DeploymentIngester, processes ProcessIngester, logger *zap.Logger) *Processor {
	return &Processor{
		audit:       audit,
		deployments: deployments,
		processes:   processes,
		logger:      logger,
	}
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
	case service.Tetragon:
		batch, err := tetragon.Read(payload, service.MaxPayloadBytes+1)
		if err != nil {
			return fmt.Errorf("%w: %w", event.ErrInvalidPayload, err)
		}
		if len(batch.Rejected) > 0 && len(batch.Records) == 0 {
			return event.ErrInvalidPayload
		}
		if err := p.processes.Ingest(ctx, cluster, batch.Records); err != nil {
			return err
		}
		if len(batch.Rejected) > 0 {
			p.logger.Warn(
				"Tetragon batch contained rejected records",
				zap.String("clusterId", cluster.ClusterID),
				zap.Stringer("batchId", accepted.Batch.ID),
				zap.Int("accepted", len(batch.Records)),
				zap.Int("filtered", batch.Filtered),
				zap.Int("rejected", len(batch.Rejected)),
			)
		}
		return nil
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
