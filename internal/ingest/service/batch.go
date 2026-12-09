package service

import (
	"errors"
	"fmt"

	"github.com/google/uuid"

	"cargowatch/internal/event"
)

const MaxPayloadBytes = 900_000 // bytes, leaving room for the broker envelope

var ErrPayloadTooLarge = errors.New("payload too large")

type Source string

const (
	Audit            Source = "audit"
	Tetragon         Source = "tetragon"
	DeploymentChange Source = "deployment"
)

// Batch carries the payload of one supported event source.
type Batch struct {
	ID      uuid.UUID
	Source  Source
	Payload []byte
}

type AcceptedBatch struct {
	ClusterID uuid.UUID
	Batch     Batch
}

func (b Batch) Validate() error {
	if b.ID == uuid.Nil {
		return fmt.Errorf("%w: empty batch ID", event.ErrInvalidPayload)
	}
	if b.Source != Audit && b.Source != Tetragon && b.Source != DeploymentChange {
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
