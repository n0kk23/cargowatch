package ingest

import (
	"context"
	"errors"
	"io"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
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
	acceptor     BatchAcceptor
	recorder     ReadyRecorder
	readyTimeout time.Duration
	logger       *zap.Logger
}

func (s *streamServer) Stream(stream ingestv1.Ingest_StreamServer) error {
	ctx := stream.Context()
	certificate, agentID, err := authenticatedAgent(ctx)
	if err != nil {
		return err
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

		// CargoAgent waits for this batch's broker receipt before sending the
		// next batch on the same stream.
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
		// DecodeBatch already validated the ID and source, so only an empty payload can reach here.
		return batchRejection(codes.InvalidArgument, "empty payload", batchID)
	case errors.Is(err, service.ErrPayloadTooLarge):
		return batchRejection(codes.ResourceExhausted, service.ErrPayloadTooLarge.Error(), batchID)
	default:
		s.logger.Warn("Batch intake failed", zap.Stringer("batchId", batchID), zap.Error(secret.RedactError(err)))
		return status.Error(codes.Unavailable, service.ErrBatchUnconfirmed.Error())
	}
}

func batchRejection(code codes.Code, message string, batchID service.BatchID) error {
	rejected := status.New(code, message)
	withDetail, err := rejected.WithDetails(&ingestv1.BatchRejection{Id: batchID.String()})
	if err != nil {
		return rejected.Err()
	}
	return withDetail.Err()
}
