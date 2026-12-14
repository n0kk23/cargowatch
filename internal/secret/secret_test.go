package secret_test

import (
	"bytes"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"syscall"
	"testing"

	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

	"cargowatch/internal/secret"
)

func TestRedactErrorKeepsSafeCategory(t *testing.T) {
	const privateEndpoint = "private-endpoint"
	failure := fmt.Errorf("connect %s: %w", privateEndpoint, &net.OpError{Op: "dial", Err: syscall.ECONNREFUSED})
	got := secret.RedactError(failure)
	if got == nil || got.Error() != "connection refused" || strings.Contains(got.Error(), privateEndpoint) {
		t.Fatalf("unexpected failure category: %v", got)
	}
	if again := secret.RedactError(fmt.Errorf("open broker: %w", got)); again.Error() != got.Error() {
		t.Fatalf("second redaction changed the failure category: %v", again)
	}
}

func TestSecretRedactsOutput(t *testing.T) {
	const raw, hidden = "private-value", "[Hidden]"
	value := secret.New(raw)
	if value.Reveal() != raw || value.IsEmpty() {
		t.Fatal("constructed secret did not retain its value")
	}

	for _, format := range []string{"%v", "%+v", "%#v", "%s", "%q", "%x"} {
		if got := fmt.Sprintf(format, value); got != hidden {
			t.Fatalf("format %s did not return the redaction marker", format)
		}
	}
	nested := struct {
		private secret.Secret
		Public  secret.Secret
	}{private: value, Public: value}
	if strings.Contains(fmt.Sprintf("%#v", nested), raw) {
		t.Fatal("formatting a struct exposed its unexported secret")
	}
	if got := fmt.Sprintf("%v", []secret.Secret{value}); got != "[[Hidden]]" {
		t.Fatal("formatting a slice did not redact its secret")
	}

	jsonValue, err := json.Marshal(nested)
	if err != nil || string(jsonValue) != `{"Public":"[Hidden]"}` {
		t.Fatal("JSON output did not redact the value")
	}
	type config struct {
		Credential secret.Secret
	}
	xmlValue, err := xml.Marshal(config{Credential: value})
	if err != nil || string(xmlValue) != "<config><Credential>[Hidden]</Credential></config>" {
		t.Fatal("XML output did not redact the value")
	}

	var output bytes.Buffer
	slog.New(slog.NewJSONHandler(&output, nil)).Info("test", slog.Any("secret", value))
	var entry struct {
		Secret string `json:"secret"`
	}
	if err := json.Unmarshal(output.Bytes(), &entry); err != nil || entry.Secret != hidden {
		t.Fatal("slog output did not redact the value")
	}

	core, observed := observer.New(zap.InfoLevel)
	zap.New(core).Info("test", zap.Any("secret", value), zap.Error(secret.RedactError(errors.New(raw))))
	entries := observed.All()
	if len(entries) != 1 {
		t.Fatalf("expected one Zap entry, got %d", len(entries))
	}
	log := entries[0].ContextMap()
	if log["secret"] != hidden || log["error"] != hidden {
		t.Fatal("Zap output did not redact the credential and error")
	}
}

func TestSecretRequiresExplicitConstruction(t *testing.T) {
	var value secret.Secret
	if !value.IsEmpty() || value.Reveal() != "" || value.String() != "[Hidden]" {
		t.Fatal("zero value should be empty and redact on output")
	}
	if err := json.Unmarshal([]byte(`"private-value"`), &value); err == nil || !value.IsEmpty() {
		t.Fatal("JSON input should require explicit construction")
	}
	if empty := secret.New(""); !empty.IsEmpty() {
		t.Fatal("constructing from an empty string should give an empty secret")
	}
}
