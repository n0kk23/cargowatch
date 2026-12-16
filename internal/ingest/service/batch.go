package service

import (
	"errors"
	"fmt"
	"time"
	"uuid"

	"cargowatch/internal/event"
)

const MaxPayloadBytes = 900_000 // bytes, leaving room for the broker envelope

const (
	QuarantineInvalidBatch        = "invalidBatch"
	QuarantineDetectionEvaluation = "detectionEvaluation"
)

var ErrPayloadTooLarge = errors.New("payload too large")

type Source string

const (
	Audit            Source = "audit"
	Hubble           Source = "hubble"
	Tetragon         Source = "tetragon"
	DeploymentChange Source = "deployment"
	ImageObservation Source = "image"
	PodSecurity      Source = "pod_security"
)

type BatchID uuid.UUID

func (id BatchID) String() string {
	return uuid.UUID(id).String()
}

// Batch carries the payload of one supported event source.
type Batch struct {
	ID      BatchID
	Source  Source
	Payload []byte
}

type AcceptedBatch struct {
	ClusterID   uuid.UUID
	Batch       Batch
	PublishedAt time.Time // Set by the consumer from broker metadata.
}

type DeliveryObserver interface {
	Retry()
	Quarantined()
}

func (b Batch) Validate() error {
	if b.ID == (BatchID{}) {
		return fmt.Errorf("%w: empty batch ID", event.ErrInvalidPayload)
	}
	switch b.Source {
	case Audit, Tetragon, Hubble, DeploymentChange, ImageObservation, PodSecurity:
	default:
		return fmt.Errorf("%w: unsupported batch source", event.ErrInvalidPayload)
	}
	if len(b.Payload) == 0 {
		return fmt.Errorf("%w: empty payload", event.ErrInvalidPayload)
	}
	if len(b.Payload) > MaxPayloadBytes {
		return ErrPayloadTooLarge
	}
	return nil
}
