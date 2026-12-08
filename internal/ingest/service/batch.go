package service

import (
	"errors"
	"fmt"

	"github.com/google/uuid"

	"cargowatch/internal/event"
)

const MaxPayloadBytes = 900_000 // bytes, leaving room for the broker envelope

var ErrPayloadTooLarge = errors.New("payload too large")

// Batch contains source-native Kubernetes Audit data.
type Batch struct {
	ID      uuid.UUID
	Payload []byte
}

type AcceptedBatch struct {
	OrganizationID uuid.UUID
	ClusterID      uuid.UUID
	Batch          Batch
}

func (b Batch) Validate() error {
	if b.ID == uuid.Nil {
		return fmt.Errorf("%w: empty batch ID", event.ErrInvalidPayload)
	}
	if len(b.Payload) == 0 {
		return fmt.Errorf("%w: empty payload", event.ErrInvalidPayload)
	}
	if len(b.Payload) > MaxPayloadBytes {
		return ErrPayloadTooLarge
	}
	return nil
}
