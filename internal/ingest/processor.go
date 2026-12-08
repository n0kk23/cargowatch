package ingest

import (
	"bytes"
	"context"
	"fmt"

	"cargowatch/internal/event"
	"cargowatch/internal/event/audit"
	"cargowatch/internal/event/audit/kubernetes"
	"cargowatch/internal/ingest/service"
)

type AuditIngester interface {
	Ingest(context.Context, event.Cluster, []audit.Event) error
}

type Processor struct {
	audit AuditIngester
}

func NewProcessor(audit AuditIngester) *Processor {
	return &Processor{audit: audit}
}

func (p *Processor) Process(ctx context.Context, accepted service.AcceptedBatch) error {
	cluster := event.Cluster{OrganizationID: accepted.OrganizationID.String(), ClusterID: accepted.ClusterID.String()}
	records, err := kubernetes.Read(bytes.NewReader(accepted.Batch.Payload))
	if err != nil {
		return fmt.Errorf("%w: %w", event.ErrInvalidPayload, err)
	}
	return p.audit.Ingest(ctx, cluster, records)
}
