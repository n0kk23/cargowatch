package ingest

import (
	"context"
	"errors"
	"io"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"cargowatch/internal/event"
	"cargowatch/internal/ingest/service"
	ingestv1 "cargowatch/internal/ingest/v1"
	"cargowatch/internal/ingest/wire"
	"cargowatch/internal/secret"
)

type BatchAcceptor interface {
	Accept(context.Context, service.AgentID, service.Batch) (duplicate bool, err error)
}

type streamServer struct {
	ingestv1.UnimplementedIngestServer
	acceptor BatchAcceptor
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

	certificate := tlsInfo.State.PeerCertificates[0]
	agentID, err := agentIdentity(certificate)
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

		if time.Now().After(certificate.NotAfter) {
			return status.Error(codes.Unauthenticated, "agent certificate expired")
		}
		input, err := wire.DecodeBatch(batch)
		if err != nil {
			return status.Error(codes.InvalidArgument, err.Error())
		}

		duplicate, err := s.acceptor.Accept(ctx, agentID, input)
		if err != nil {
			return s.acceptError(agentID, input.ID, err)
		}
		receipt := &ingestv1.Receipt{Id: batch.GetId(), Duplicate: duplicate}
		if err := stream.Send(receipt); err != nil {
			return err
		}
	}
}

func (s *streamServer) acceptError(agentID service.AgentID, batchID service.BatchID, err error) error {
	switch {
	case errors.Is(err, service.ErrRegistryUnavailable):
		s.logger.Warn("Agent lookup failed", zap.Stringer("agentId", agentID), zap.Error(secret.RedactError(err)))
		return status.Error(codes.Unavailable, service.ErrRegistryUnavailable.Error())
	case errors.Is(err, service.ErrBatchUnconfirmed):
		s.logger.Warn("Batch publication failed", zap.Stringer("batchId", batchID), zap.Error(secret.RedactError(err)))
		return status.Error(codes.Unavailable, service.ErrBatchUnconfirmed.Error())
	case errors.Is(err, service.ErrAgentUnavailable):
		return status.Error(codes.PermissionDenied, service.ErrAgentUnavailable.Error())
	case errors.Is(err, event.ErrInvalidPayload):
		return status.Error(codes.InvalidArgument, "empty payload")
	case errors.Is(err, service.ErrPayloadTooLarge):
		return status.Error(codes.ResourceExhausted, service.ErrPayloadTooLarge.Error())
	default:
		s.logger.Warn("Batch intake failed", zap.Stringer("batchId", batchID), zap.Error(secret.RedactError(err)))
		return status.Error(codes.Unavailable, service.ErrBatchUnconfirmed.Error())
	}
}
