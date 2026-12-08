package ingest

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/google/uuid"

	"cargowatch/internal/secret"
)

const agentURIPrefix = "urn:cargowatch:agent:"

func agentIdentity(cert *x509.Certificate) (uuid.UUID, error) {
	if len(cert.URIs) != 1 {
		return uuid.Nil, errors.New("exactly one URI SAN is required")
	}

	idText, ok := strings.CutPrefix(cert.URIs[0].String(), agentURIPrefix)
	id, err := uuid.Parse(idText)
	if !ok || err != nil || id == uuid.Nil || id.String() != idText {
		return uuid.Nil, errors.New("invalid agent URI SAN")
	}
	return id, nil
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
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return nil, errors.New("no ingest client CA certificates found")
	}
	return &tls.Config{
		MinVersion:             tls.VersionTLS13,
		Certificates:           []tls.Certificate{serverCert},
		ClientAuth:             tls.RequireAndVerifyClientCert,
		ClientCAs:              roots,
		SessionTicketsDisabled: true,
		VerifyConnection: func(state tls.ConnectionState) error {
			if len(state.PeerCertificates) == 0 {
				return errors.New("client certificate required")
			}
			if _, err := agentIdentity(state.PeerCertificates[0]); err != nil {
				return err
			}
			return nil
		},
	}, nil
}
