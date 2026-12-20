package ingest

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	"cargowatch/internal/ingest/service"
	ingestv1 "cargowatch/internal/ingest/v1"
)

const maxReceiveBytes = service.MaxPayloadBytes + 1_024 // bytes, including protobuf framing fields

type Config struct {
	Address         string
	TLSDirectory    string
	ReadyTimeout    time.Duration
	ShutdownTimeout time.Duration
}

type Server struct {
	grpc            *grpc.Server
	listener        net.Listener
	shutdownTimeout time.Duration
}

func Open(ctx context.Context, config Config, acceptor BatchAcceptor, recorder ReadyRecorder, logger *zap.Logger) (*Server, error) {
	if acceptor == nil {
		return nil, errors.New("gRPC ingest requires a batch acceptor")
	}
	if recorder == nil || config.ReadyTimeout <= 0 {
		return nil, errors.New("gRPC ingest requires a readiness recorder and timeout")
	}
	tlsConfig, err := loadTLS(config)
	if err != nil {
		return nil, err
	}

	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", config.Address)
	if err != nil {
		return nil, fmt.Errorf("listen for gRPC ingest: %w", err)
	}

	grpcServer := grpc.NewServer(grpc.Creds(credentials.NewTLS(tlsConfig)), grpc.MaxRecvMsgSize(maxReceiveBytes))
	ingestv1.RegisterIngestServer(grpcServer, &streamServer{
		acceptor:     acceptor,
		recorder:     recorder,
		readyTimeout: config.ReadyTimeout,
		logger:       logger,
	})
	return &Server{grpc: grpcServer, listener: listener, shutdownTimeout: config.ShutdownTimeout}, nil
}

func (s *Server) Run(ctx context.Context) error {
	done := make(chan error, 1)
	go func() { done <- s.grpc.Serve(s.listener) }()

	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		drained := make(chan struct{})
		go func() {
			s.grpc.GracefulStop()
			close(drained)
		}()

		// Agent streams can remain open indefinitely. After the deadline, any
		// batch without a receipt is retried by the agent on another replica.
		deadline := time.NewTimer(s.shutdownTimeout)
		defer deadline.Stop()
		select {
		case <-drained:
		case <-deadline.C:
			s.grpc.Stop()
			<-drained
		}
		<-done
		return nil
	}
}
