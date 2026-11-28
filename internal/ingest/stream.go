package ingest

import (
	"context"
	"errors"
	"io"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	ingestv1 "cargowatch/internal/ingest/v1"
)

const maxPayload = 900_000 // bytes, leaving room for the broker envelope

type AgentRegistry interface {
	FindEnabledAgentScope(context.Context, uuid.UUID) (organizationID, clusterID uuid.UUID, err error)
}

type Broker interface {
	// Publish returns success after the broker confirms storage or recognizes a duplicate.
	Publish(context.Context, *ingestv1.AcceptedBatch) (duplicate bool, err error)
}

type streamServer struct {
	ingestv1.UnimplementedIngestServer
	registry AgentRegistry
	broker   Broker
	logger   *zap.Logger
}

func (s *streamServer) Stream(stream ingestv1.Ingest_StreamServer) error {
	ctx := stream.Context()
	peerInfo, ok := peer.FromContext(ctx)
	if !ok {
		return status.Error(codes.Unauthenticated, "client certificate required")
	}
	tlsInfo, ok := peerInfo.AuthInfo.(credentials.TLSInfo)
	if !ok || len(tlsInfo.State.PeerCertificates) == 0 {
		return status.Error(codes.Unauthenticated, "client certificate required")
	}
	agentID, err := agentIdentity(tlsInfo.State.PeerCertificates[0])
	if err != nil {
		return status.Error(codes.Unauthenticated, "invalid agent identity")
	}

	for {
		batch, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}

		if time.Now().After(tlsInfo.State.PeerCertificates[0].NotAfter) {
			return status.Error(codes.Unauthenticated, "agent certificate expired")
		}
		if err := validateBatch(batch); err != nil {
			return err
		}

		receipt, err := s.accept(ctx, agentID, batch)
		if err != nil {
			return err
		}
		if err := stream.Send(receipt); err != nil {
			return err
		}
	}
}

func validateBatch(batch *ingestv1.Batch) error {
	id, err := uuid.Parse(batch.GetId())
	if err != nil || id == uuid.Nil || id.String() != batch.GetId() {
		return status.Error(codes.InvalidArgument, "batch ID must be a canonical nonzero UUID")
	}
	switch batch.GetSource() {
	case ingestv1.Source_SOURCE_KUBERNETES_AUDIT, ingestv1.Source_SOURCE_TETRAGON, ingestv1.Source_SOURCE_CILIUM_HUBBLE:
	default:
		return status.Error(codes.InvalidArgument, "unsupported source")
	}
	if len(batch.GetPayload()) == 0 {
		return status.Error(codes.InvalidArgument, "empty payload")
	}
	if len(batch.GetPayload()) > maxPayload {
		return status.Error(codes.ResourceExhausted, "payload too large")
	}
	return nil
}

func (s *streamServer) accept(ctx context.Context, agentID uuid.UUID, batch *ingestv1.Batch) (*ingestv1.Receipt, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	organizationID, clusterID, err := s.registry.FindEnabledAgentScope(ctx, agentID)
	if err != nil {
		s.logger.Warn("Agent lookup failed", zap.Stringer("agentId", agentID), zap.Error(err))
		return nil, status.Error(codes.Unavailable, "agent registry unavailable")
	}
	if organizationID == uuid.Nil || clusterID == uuid.Nil {
		return nil, status.Error(codes.PermissionDenied, "agent or cluster disabled or missing")
	}

	duplicate, err := s.broker.Publish(ctx, &ingestv1.AcceptedBatch{
		OrganizationId: organizationID.String(),
		ClusterId:      clusterID.String(),
		Batch:          batch,
	})
	if err != nil {
		s.logger.Warn("Batch publication failed", zap.String("batchId", batch.GetId()), zap.Error(err))
		return nil, status.Error(codes.Unavailable, "batch publication unconfirmed")
	}
	return &ingestv1.Receipt{Id: batch.GetId(), Duplicate: duplicate}, nil
}
