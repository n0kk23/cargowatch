package ingest

import (
	"bytes"
	"context"
	"fmt"

	"github.com/google/uuid"

	"cargowatch/internal/event"
	"cargowatch/internal/event/audit"
	"cargowatch/internal/event/audit/kubernetes"
	ingestv1 "cargowatch/internal/ingest/v1"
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

func (p *Processor) Process(ctx context.Context, accepted *ingestv1.AcceptedBatch) error {
	cluster := event.Cluster{OrganizationID: accepted.GetOrganizationId(), ClusterID: accepted.GetClusterId()}
	organizationID, organizationErr := uuid.Parse(cluster.OrganizationID)
	clusterID, clusterErr := uuid.Parse(cluster.ClusterID)
	if organizationErr != nil || organizationID == uuid.Nil || organizationID.String() != cluster.OrganizationID ||
		clusterErr != nil || clusterID == uuid.Nil || clusterID.String() != cluster.ClusterID {
		return fmt.Errorf("%w: invalid batch scope", event.ErrInvalidPayload)
	}

	batch := accepted.GetBatch()
	if err := validateBatch(batch); err != nil {
		return fmt.Errorf("%w: %w", event.ErrInvalidPayload, err)
	}

	records, err := kubernetes.Read(bytes.NewReader(batch.GetPayload()))
	if err != nil {
		return fmt.Errorf("%w: %w", event.ErrInvalidPayload, err)
	}
	return p.audit.Ingest(ctx, cluster, records)
}
