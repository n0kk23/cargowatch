package ingest

import (
	"context"
	"strings"
	"time"
	"unicode"

	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	"k8s.io/apimachinery/pkg/util/validation"

	"cargowatch/internal/ingest/service"
	ingestv1 "cargowatch/internal/ingest/v1"
	"cargowatch/internal/ingest/wire"
	"cargowatch/internal/secret"
)

const maxAgentVersionBytes = 128 // bytes in a reported agent version

type ReadyRecorder interface {
	RecordAgentReady(context.Context, service.AgentID, service.ReadyReport) (bool, error)
}

func (s *streamServer) Ready(ctx context.Context, request *ingestv1.ReadyRequest) (*emptypb.Empty, error) {
	certificate, agentID, err := authenticatedAgent(ctx)
	if err != nil {
		return nil, err
	}
	if time.Now().After(certificate.NotAfter) {
		return nil, status.Error(codes.Unauthenticated, "agent certificate expired")
	}

	source := wire.DecodeSource(request.GetSource())
	if source == "" {
		return nil, status.Error(codes.InvalidArgument, "unsupported ready source")
	}
	node := request.GetNodeName()
	if node != "" && len(validation.IsDNS1123Subdomain(node)) != 0 {
		return nil, status.Error(codes.InvalidArgument, "invalid node name")
	}
	version := request.GetAgentVersion()
	if len(version) > maxAgentVersionBytes || strings.TrimSpace(version) == "" || strings.ContainsFunc(version, unicode.IsControl) {
		return nil, status.Error(codes.InvalidArgument, "invalid agent version")
	}
	interval := request.GetReportIntervalSeconds()
	if interval <= 0 {
		return nil, status.Error(codes.InvalidArgument, "report interval must be positive")
	}

	var diagnostics *service.CollectorDiagnostics
	if snapshot := request.GetDiagnostics(); snapshot != nil {
		if snapshot.QueueBytes < 0 || snapshot.QueueBatches < 0 ||
			snapshot.GetUnacknowledgedSeconds() < 0 || snapshot.GetDiscardedRecords() < 0 ||
			(snapshot.QueueBatches == 0 && snapshot.UnacknowledgedSeconds != nil) {
			return nil, status.Error(codes.InvalidArgument, "invalid collector diagnostics")
		}
		diagnostics = &service.CollectorDiagnostics{
			QueueBytes:            snapshot.QueueBytes,
			QueueBatches:          snapshot.QueueBatches,
			UnacknowledgedSeconds: snapshot.UnacknowledgedSeconds,
			DiscardedRecords:      snapshot.DiscardedRecords,
		}
	}

	ctx, cancel := context.WithTimeout(ctx, s.readyTimeout)
	defer cancel()
	recorded, err := s.recorder.RecordAgentReady(ctx, agentID, service.ReadyReport{
		NodeName:              node,
		Source:                source,
		AgentVersion:          version,
		ReportIntervalSeconds: interval,
		Diagnostics:           diagnostics,
	})
	if err != nil {
		s.logger.Warn("Agent readiness write failed", zap.Stringer("agentId", agentID), zap.Error(secret.RedactError(err)))
		return nil, status.Error(codes.Unavailable, service.ErrRegistryUnavailable.Error())
	}
	if !recorded {
		return nil, status.Error(codes.PermissionDenied, service.ErrAgentUnavailable.Error())
	}
	return &emptypb.Empty{}, nil
}
