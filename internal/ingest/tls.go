package ingest

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"uuid"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"cargowatch/internal/ingest/service"
	"cargowatch/internal/secret"
)

const (
	agentURIPrefix        = "urn:cargowatch:agent:"
	serverCertificateFile = "server.crt"
	serverKeyFile         = "server.key"
	clientCAFile          = "ca.crt"
)

// ReadAgentIdentity reads the first certificate in a PEM chain. The gRPC
// handshake verifies certificate trust when the registered agent connects.
func ReadAgentIdentity(path string) (service.AgentID, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return service.AgentID{}, fmt.Errorf("read agent certificate: %w", err)
	}
	block, _ := pem.Decode(data)
	if block == nil || block.Type != "CERTIFICATE" {
		return service.AgentID{}, errors.New("agent certificate must be PEM encoded")
	}
	certificate, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		return service.AgentID{}, errors.New("invalid agent certificate")
	}
	return agentIdentity(certificate)
}

func authenticatedAgent(ctx context.Context) (*x509.Certificate, service.AgentID, error) {
	peerInfo, ok := peer.FromContext(ctx)
	if !ok {
		return nil, service.AgentID{}, status.Error(codes.Unauthenticated, "client certificate required")
	}
	tlsInfo, ok := peerInfo.AuthInfo.(credentials.TLSInfo)
	if !ok || len(tlsInfo.State.PeerCertificates) == 0 {
		return nil, service.AgentID{}, status.Error(codes.Unauthenticated, "client certificate required")
	}

	certificate := tlsInfo.State.PeerCertificates[0]
	agentID, err := agentIdentity(certificate)
	if err != nil {
		return nil, service.AgentID{}, status.Error(codes.Unauthenticated, "invalid agent identity")
	}
	return certificate, agentID, nil
}

func agentIdentity(cert *x509.Certificate) (service.AgentID, error) {
	if cert == nil {
		return service.AgentID{}, errors.New("client certificate required")
	}
	if len(cert.URIs) != 1 || cert.URIs[0] == nil {
		return service.AgentID{}, errors.New("exactly one URI SAN is required")
	}

	idText, ok := strings.CutPrefix(cert.URIs[0].String(), agentURIPrefix)
	id, err := uuid.Parse(idText)
	if !ok || err != nil || id == uuid.Nil() || id.String() != idText {
		return service.AgentID{}, errors.New("invalid agent URI SAN")
	}
	return service.AgentID(id), nil
}

func loadTLS(config Config) (*tls.Config, error) {
	if config.TLSDirectory == "" {
		return nil, errors.New("gRPC ingest requires a TLS directory")
	}

	certificatePath := filepath.Join(config.TLSDirectory, serverCertificateFile)
	keyPath := filepath.Join(config.TLSDirectory, serverKeyFile)
	serverCert, err := tls.LoadX509KeyPair(certificatePath, keyPath)
	if err != nil {
		if pathErr, ok := errors.AsType[*os.PathError](err); ok {
			return nil, fmt.Errorf("read ingest server certificate or key: %w", pathErr)
		}
		return nil, fmt.Errorf("invalid ingest server certificate or key in %q: %w", config.TLSDirectory, secret.RedactError(err))
	}

	caPath := filepath.Join(config.TLSDirectory, clientCAFile)
	ca, err := os.ReadFile(caPath)
	if err != nil {
		return nil, fmt.Errorf("read ingest client CA: %w", err)
	}
	clientCAs := x509.NewCertPool()
	if !clientCAs.AppendCertsFromPEM(ca) {
		return nil, fmt.Errorf("no ingest client CA certificates found in %q", caPath)
	}

	certificates := []tls.Certificate{serverCert}
	return &tls.Config{
		MinVersion:             tls.VersionTLS13,
		Certificates:           certificates,
		ClientAuth:             tls.RequireAndVerifyClientCert,
		ClientCAs:              clientCAs,
		SessionTicketsDisabled: true,
	}, nil
}
