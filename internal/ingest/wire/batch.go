package wire

import (
	"errors"

	"github.com/google/uuid"

	"cargowatch/internal/ingest/service"
	ingestv1 "cargowatch/internal/ingest/v1"
)

func DecodeBatch(message *ingestv1.Batch) (service.Batch, error) {
	rawID := message.GetId()
	id, err := uuid.Parse(rawID)
	if err != nil || id == uuid.Nil || id.String() != rawID {
		return service.Batch{}, errors.New("batch ID must be a canonical nonzero UUID")
	}
	if message.GetSource() != ingestv1.Source_SOURCE_KUBERNETES_AUDIT {
		return service.Batch{}, errors.New("only Kubernetes Audit batches are supported")
	}

	return service.Batch{ID: id, Payload: message.GetPayload()}, nil
}

func DecodeAcceptedBatch(message *ingestv1.AcceptedBatch) (service.AcceptedBatch, error) {
	organizationID, organizationErr := uuid.Parse(message.GetOrganizationId())
	clusterID, clusterErr := uuid.Parse(message.GetClusterId())
	if organizationErr != nil || organizationID == uuid.Nil || organizationID.String() != message.GetOrganizationId() ||
		clusterErr != nil || clusterID == uuid.Nil || clusterID.String() != message.GetClusterId() {
		return service.AcceptedBatch{}, errors.New("invalid batch scope")
	}

	batch, err := DecodeBatch(message.GetBatch())
	if err != nil {
		return service.AcceptedBatch{}, err
	}
	if err := batch.Validate(); err != nil {
		return service.AcceptedBatch{}, err
	}
	return service.AcceptedBatch{OrganizationID: organizationID, ClusterID: clusterID, Batch: batch}, nil
}

func EncodeAcceptedBatch(accepted service.AcceptedBatch) *ingestv1.AcceptedBatch {
	return &ingestv1.AcceptedBatch{
		OrganizationId: accepted.OrganizationID.String(),
		ClusterId:      accepted.ClusterID.String(),
		Batch: &ingestv1.Batch{
			Id:      accepted.Batch.ID.String(),
			Source:  ingestv1.Source_SOURCE_KUBERNETES_AUDIT,
			Payload: accepted.Batch.Payload,
		},
	}
}
