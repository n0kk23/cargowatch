package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
)

var (
	ErrRegistryUnavailable = errors.New("agent registry unavailable")
	ErrAgentUnavailable    = errors.New("agent or cluster disabled or missing")
	ErrBatchUnconfirmed    = errors.New("batch publication unconfirmed")
)

type AgentRegistry interface {
	FindEnabledAgentScope(context.Context, uuid.UUID) (organizationID, clusterID uuid.UUID, err error)
}

type Broker interface {
	// Publish returns success after the broker confirms storage or recognizes a duplicate.
	Publish(context.Context, AcceptedBatch) (duplicate bool, err error)
}

type Service struct {
	registry AgentRegistry
	broker   Broker
}

func New(registry AgentRegistry, broker Broker) *Service {
	return &Service{registry: registry, broker: broker}
}

func (s *Service) Accept(ctx context.Context, agentID uuid.UUID, batch Batch) (bool, error) {
	if err := batch.Validate(); err != nil {
		return false, err
	}

	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	organizationID, clusterID, err := s.registry.FindEnabledAgentScope(ctx, agentID)
	if err != nil {
		return false, fmt.Errorf("%w: %w", ErrRegistryUnavailable, err)
	}
	if organizationID == uuid.Nil || clusterID == uuid.Nil {
		return false, ErrAgentUnavailable
	}

	duplicate, err := s.broker.Publish(ctx, AcceptedBatch{
		OrganizationID: organizationID,
		ClusterID:      clusterID,
		Batch:          batch,
	})
	if err != nil {
		return false, fmt.Errorf("%w: %w", ErrBatchUnconfirmed, err)
	}
	return duplicate, nil
}
