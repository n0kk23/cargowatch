package service

import (
	"context"
	"errors"
	"fmt"
	"time"
	"uuid"
)

var (
	ErrRegistryUnavailable = errors.New("agent registry unavailable")
	ErrAgentUnavailable    = errors.New("agent or cluster disabled or missing")
	ErrBatchUnconfirmed    = errors.New("batch publication unconfirmed")
)

type AgentID uuid.UUID

func (id AgentID) String() string {
	return uuid.UUID(id).String()
}

type AgentRegistry interface {
	FindEnabledAgentCluster(context.Context, AgentID) (uuid.UUID, error)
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

func (s *Service) Accept(ctx context.Context, agentID AgentID, batch Batch) (bool, error) {
	if err := batch.Validate(); err != nil {
		return false, err
	}

	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	clusterID, err := s.registry.FindEnabledAgentCluster(ctx, agentID)
	if err != nil {
		return false, fmt.Errorf("%w: %w", ErrRegistryUnavailable, err)
	}
	if clusterID == uuid.Nil() {
		return false, ErrAgentUnavailable
	}

	duplicate, err := s.broker.Publish(ctx, AcceptedBatch{
		ClusterID: clusterID,
		Batch:     batch,
	})
	if err != nil {
		return false, fmt.Errorf("%w: %w", ErrBatchUnconfirmed, err)
	}
	return duplicate, nil
}
