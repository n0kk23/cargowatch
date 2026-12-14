package wire

import (
	"errors"
	"uuid"

	"cargowatch/internal/ingest/service"
	ingestv1 "cargowatch/internal/ingest/v1"
)

func DecodeBatch(message *ingestv1.Batch) (service.Batch, error) {
	rawID := message.GetId()
	id, err := uuid.Parse(rawID)
	if err != nil || id == uuid.Nil() || id.String() != rawID {
		return service.Batch{}, errors.New("batch ID must be a canonical nonzero UUID")
	}
	source := DecodeSource(message.GetSource())
	if source == "" {
		return service.Batch{}, errors.New("unsupported batch source")
	}

	return service.Batch{ID: service.BatchID(id), Source: source, Payload: message.GetPayload()}, nil
}

func DecodeSource(source ingestv1.Source) service.Source {
	switch source {
	case ingestv1.Source_SOURCE_KUBERNETES_AUDIT:
		return service.Audit
	case ingestv1.Source_SOURCE_CILIUM_HUBBLE:
		return service.Hubble
	case ingestv1.Source_SOURCE_TETRAGON:
		return service.Tetragon
	case ingestv1.Source_SOURCE_KUBERNETES_DEPLOYMENT_CHANGE:
		return service.DeploymentChange
	case ingestv1.Source_SOURCE_KUBERNETES_IMAGE_OBSERVATION:
		return service.ImageObservation
	case ingestv1.Source_SOURCE_KUBERNETES_POD_SECURITY:
		return service.PodSecurity
	default:
		return ""
	}
}

func DecodeAcceptedBatch(message *ingestv1.AcceptedBatch) (service.AcceptedBatch, error) {
	clusterID, clusterErr := uuid.Parse(message.GetClusterId())
	if clusterErr != nil || clusterID == uuid.Nil() || clusterID.String() != message.GetClusterId() {
		return service.AcceptedBatch{}, errors.New("invalid batch scope")
	}

	batch, err := DecodeBatch(message.GetBatch())
	if err != nil {
		return service.AcceptedBatch{}, err
	}
	if err := batch.Validate(); err != nil {
		return service.AcceptedBatch{}, err
	}
	return service.AcceptedBatch{ClusterID: clusterID, Batch: batch}, nil
}

func EncodeAcceptedBatch(accepted service.AcceptedBatch) *ingestv1.AcceptedBatch {
	var source ingestv1.Source
	switch accepted.Batch.Source {
	case service.Audit:
		source = ingestv1.Source_SOURCE_KUBERNETES_AUDIT
	case service.Hubble:
		source = ingestv1.Source_SOURCE_CILIUM_HUBBLE
	case service.Tetragon:
		source = ingestv1.Source_SOURCE_TETRAGON
	case service.DeploymentChange:
		source = ingestv1.Source_SOURCE_KUBERNETES_DEPLOYMENT_CHANGE
	case service.ImageObservation:
		source = ingestv1.Source_SOURCE_KUBERNETES_IMAGE_OBSERVATION
	case service.PodSecurity:
		source = ingestv1.Source_SOURCE_KUBERNETES_POD_SECURITY
	}

	return &ingestv1.AcceptedBatch{
		ClusterId: accepted.ClusterID.String(),
		Batch: &ingestv1.Batch{
			Id:      accepted.Batch.ID.String(),
			Source:  source,
			Payload: accepted.Batch.Payload,
		},
	}
}
