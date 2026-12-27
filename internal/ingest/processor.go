package ingest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"uuid"

	"go.uber.org/zap"

	"cargowatch/internal/event"
	"cargowatch/internal/event/audit"
	"cargowatch/internal/event/audit/kubernetes"
	"cargowatch/internal/event/deployment"
	"cargowatch/internal/event/flow"
	"cargowatch/internal/event/flow/hubble"
	"cargowatch/internal/event/image"
	"cargowatch/internal/event/image/observation"
	"cargowatch/internal/event/podsecurity"
	"cargowatch/internal/event/process"
	"cargowatch/internal/event/process/tetragon"
	"cargowatch/internal/ingest/service"
	"cargowatch/internal/secret"
)

type AuditIngester interface {
	Ingest(context.Context, uuid.UUID, []audit.Event) error
}

type DeploymentIngester interface {
	Ingest(context.Context, uuid.UUID, deployment.Transition) error
}

type ProcessIngester interface {
	Ingest(context.Context, uuid.UUID, []process.Event) error
}

type FlowIngester interface {
	Ingest(context.Context, uuid.UUID, []flow.Observation) error
}

type ImageIngester interface {
	Ingest(context.Context, uuid.UUID, []image.Event) error
}

type PodSecurityIngester interface {
	Ingest(context.Context, podsecurity.Event) error
}

type Detector interface {
	DetectAudit(context.Context, uuid.UUID, []audit.Event) error
	DetectProcess(context.Context, uuid.UUID, []process.Event) error
	DetectFlow(context.Context, uuid.UUID, []flow.Observation) error
	DetectPodSecurity(context.Context, podsecurity.Event) error
}

type DetectionMode interface {
	DetectionEnabled(context.Context) (bool, error)
}

type EventWriteObserver interface {
	EventsStored(service.AcceptedBatch)
}

type Processor struct {
	audit       AuditIngester
	auditReader kubernetes.Reader
	deployments DeploymentIngester
	processes   ProcessIngester
	flows       FlowIngester
	images      ImageIngester
	podSecurity PodSecurityIngester
	detector    Detector
	mode        DetectionMode
	observer    EventWriteObserver
	logger      *zap.Logger
}

func NewProcessor(audit AuditIngester, auditReader kubernetes.Reader, deployments DeploymentIngester, processes ProcessIngester, flows FlowIngester, images ImageIngester, podSecurity PodSecurityIngester, detector Detector, mode DetectionMode, observer EventWriteObserver, logger *zap.Logger) *Processor {
	return &Processor{
		audit:       audit,
		auditReader: auditReader,
		deployments: deployments,
		processes:   processes,
		flows:       flows,
		images:      images,
		podSecurity: podSecurity,
		detector:    detector,
		mode:        mode,
		observer:    observer,
		logger:      logger,
	}
}

func (p *Processor) Process(ctx context.Context, accepted service.AcceptedBatch) error {
	detector := p.detector
	switch accepted.Batch.Source {
	case service.Audit, service.Tetragon, service.Hubble, service.PodSecurity:
		if detector != nil && p.mode != nil {
			// Read the shared mode once per attempt. A failed read must leave
			// the batch eligible for retry, since detection might be enabled.
			enabled, err := p.mode.DetectionEnabled(ctx)
			if err != nil {
				return fmt.Errorf("read detection mode: %w", secret.RedactError(err))
			}
			if !enabled {
				detector = nil
			}
		}
	}

	stored := func(err error) error {
		if err == nil && p.observer != nil {
			p.observer.EventsStored(accepted)
		}
		return err
	}

	payload := bytes.NewReader(accepted.Batch.Payload)
	switch accepted.Batch.Source {
	case service.Audit:
		records, err := p.auditReader.Read(payload)
		if err != nil {
			return fmt.Errorf("%w: %w", event.ErrInvalidPayload, err)
		}
		if err := stored(p.audit.Ingest(ctx, accepted.ClusterID, records)); err != nil || detector == nil {
			return err
		}
		// Detection reads persisted events. On failure the broker retries the
		// batch, whose events and alerts retain their ClickHouse keys.
		return detector.DetectAudit(ctx, accepted.ClusterID, records)
	case service.Tetragon:
		batch, err := tetragon.Read(payload, service.MaxPayloadBytes+1)
		if err != nil {
			return fmt.Errorf("%w: %w", event.ErrInvalidPayload, err)
		}
		if len(batch.Rejected) > 0 && len(batch.Records) == 0 {
			return event.ErrInvalidPayload
		}
		if err := stored(p.processes.Ingest(ctx, accepted.ClusterID, batch.Records)); err != nil {
			return err
		}
		if detector != nil {
			if err := detector.DetectProcess(ctx, accepted.ClusterID, batch.Records); err != nil {
				return err
			}
		}
		if len(batch.Rejected) > 0 {
			p.logger.Warn(
				"Tetragon batch contained rejected records",
				zap.Stringer("clusterId", accepted.ClusterID),
				zap.Stringer("batchId", accepted.Batch.ID),
				zap.Int("accepted", len(batch.Records)),
				zap.Int("filtered", batch.Filtered),
				zap.Int("rejected", len(batch.Rejected)),
			)
		}
		return nil
	case service.Hubble:
		records, err := hubble.Read(payload)
		if err != nil {
			return err
		}
		if err := stored(p.flows.Ingest(ctx, accepted.ClusterID, records)); err != nil || detector == nil {
			return err
		}
		return detector.DetectFlow(ctx, accepted.ClusterID, records)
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
		return stored(p.deployments.Ingest(ctx, accepted.ClusterID, change))
	case service.ImageObservation:
		snapshot, err := observation.Read(payload)
		if err != nil {
			return event.ErrInvalidPayload
		}
		records, err := snapshot.Normalize()
		if err != nil {
			return event.ErrInvalidPayload
		}
		return stored(p.images.Ingest(ctx, accepted.ClusterID, records))
	case service.PodSecurity:
		var security podsecurity.Observation
		decoder := json.NewDecoder(payload)
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&security); err != nil {
			return event.ErrInvalidPayload
		}
		var trailing json.RawMessage
		if err := decoder.Decode(&trailing); err != io.EOF {
			return event.ErrInvalidPayload
		}
		record := podsecurity.Event{ID: uuid.UUID(accepted.Batch.ID), ClusterID: accepted.ClusterID, Observation: security}
		if err := stored(p.podSecurity.Ingest(ctx, record)); err != nil || detector == nil {
			return err
		}
		return detector.DetectPodSecurity(ctx, record)
	default:
		return event.ErrInvalidPayload
	}
}
