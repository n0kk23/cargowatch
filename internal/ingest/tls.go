package ingest

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"strings"
	"uuid"

	"cargowatch/internal/ingest/service"
	"cargowatch/internal/secret"
)

const agentURIPrefix = "urn:cargowatch:agent:"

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
	serverCert, err := tls.LoadX509KeyPair(config.CertificatePath, config.KeyPath.Reveal())
	if err != nil {
		return nil, fmt.Errorf("load ingest server certificate and key: %w", secret.RedactError(err))
	}

	ca, err := os.ReadFile(config.ClientCAPath)
	if err != nil {
		return nil, fmt.Errorf("read ingest client CA: %w", err)
	}
	clientCAs := x509.NewCertPool()
	if !clientCAs.AppendCertsFromPEM(ca) {
		return nil, errors.New("no ingest client CA certificates found")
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
