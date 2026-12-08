package ingest

import (
	"context"
	"errors"
	"fmt"
	"net"

	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	"cargowatch/internal/ingest/service"
	ingestv1 "cargowatch/internal/ingest/v1"
	"cargowatch/internal/secret"
)

type Config struct {
	Address         string
	CertificatePath string
	KeyPath         secret.Secret
	ClientCAPath    string
}

type Server struct {
	grpc     *grpc.Server
	listener net.Listener
}

func Open(ctx context.Context, config Config, acceptor BatchAcceptor, logger *zap.Logger) (*Server, error) {
	if acceptor == nil {
		return nil, errors.New("gRPC ingest requires a batch acceptor")
	}
	tlsConfig, err := loadTLS(config)
	if err != nil {
		return nil, err
	}

	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", config.Address)
	if err != nil {
		return nil, fmt.Errorf("listen for gRPC ingest: %w", err)
	}

	const maxBatch = service.MaxPayloadBytes + 1_024 // bytes, including protobuf framing fields
	grpcServer := grpc.NewServer(grpc.Creds(credentials.NewTLS(tlsConfig)), grpc.MaxRecvMsgSize(maxBatch))
	ingestv1.RegisterIngestServer(grpcServer, &streamServer{
		acceptor: acceptor,
		logger:   logger,
	})
	return &Server{grpc: grpcServer, listener: listener}, nil
}

func (s *Server) Run(ctx context.Context) error {
	defer s.listener.Close()

	done := make(chan error, 1)
	go func() { done <- s.grpc.Serve(s.listener) }()

	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		s.grpc.Stop()
		<-done
		return nil
	}
}
