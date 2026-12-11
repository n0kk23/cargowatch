package ingest

import (
	"crypto/x509"
	"net/url"
	"testing"

	"cargowatch/internal/ingest/service"
)

func TestAgentIdentityRejectsMissingCertificateOrURI(t *testing.T) {
	t.Run("missing certificate", func(t *testing.T) {
		if id, err := agentIdentity(nil); err == nil || id != (service.AgentID{}) {
			t.Fatal("expected a missing certificate to be rejected")
		}
	})

	t.Run("nil URI", func(t *testing.T) {
		certificate := &x509.Certificate{URIs: []*url.URL{nil}}
		if id, err := agentIdentity(certificate); err == nil || id != (service.AgentID{}) {
			t.Fatal("expected a nil URI SAN to be rejected")
		}
	})
}
