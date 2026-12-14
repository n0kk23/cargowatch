package oidc

import (
	"crypto/ed25519"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	oidcsdk "github.com/coreos/go-oidc/v3/oidc"
	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
	"golang.org/x/oauth2"
	"sigs.k8s.io/randfill"

	"cargowatch/internal/secret"
)

func TestAuthorizationURLAllowsExistingOIDCSession(t *testing.T) {
	client := &Client{canRegister: true, oauth: oauth2.Config{
		ClientID: "cargowatch-web",
		Endpoint: oauth2.Endpoint{AuthURL: "https://login.example/authorize"},
	}}
	for _, test := range []struct {
		name     string
		register bool
		prompt   string
	}{
		{name: "login"},
		{name: "registration", register: true, prompt: "create"},
	} {
		t.Run(test.name, func(t *testing.T) {
			const verifier = "01234567890123456789012345678901234567890123456789"
			target, err := url.Parse(client.AuthorizationURL(secret.New("state"), secret.New("nonce"), secret.New(verifier), test.register).Reveal())
			if err != nil {
				t.Fatal(err)
			}
			query := target.Query()
			if query.Has("prompt") != test.register || query.Get("prompt") != test.prompt ||
				query.Get("code_challenge_method") != "S256" || query.Get("code_challenge") != oauth2.S256ChallengeFromVerifier(verifier) ||
				query.Get("state") != "state" || query.Get("nonce") != "nonce" {
				t.Fatalf("unexpected authorization query: %v", query)
			}
		})
	}
}

const (
	testClientID  = "cargowatch-web"
	discoveryPath = "/.well-known/openid-configuration"
)

func TestClientRetriesDiscoveryAndJWKS(t *testing.T) {
	var seed [ed25519.SeedSize]byte
	randfill.NewWithSeed(2).Fill(&seed)
	key := jose.JSONWebKey{Key: ed25519.NewKeyFromSeed(seed[:]), KeyID: "test-key"}
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.EdDSA, Key: key}, nil)
	if err != nil {
		t.Fatal(err)
	}

	var discoveryCalls, keyCalls, tokenCalls atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+discoveryPath, func(w http.ResponseWriter, r *http.Request) {
		if discoveryCalls.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		writeDiscovery(t, w, r)
	})
	mux.HandleFunc("GET /jwks", func(w http.ResponseWriter, _ *http.Request) {
		if keyCalls.Add(1) == 1 {
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		writeTestJSON(t, w, jose.JSONWebKeySet{Keys: []jose.JSONWebKey{key.Public()}})
	})
	groups := []string{"/cargowatch/admin"}
	mux.HandleFunc("POST /token", func(w http.ResponseWriter, r *http.Request) {
		tokenCalls.Add(1)
		claims := jwt.Claims{
			Issuer:   "http://" + r.Host,
			Subject:  "test-user",
			Audience: jwt.Audience{testClientID},
			Expiry:   jwt.NewNumericDate(time.Date(9999, 1, 1, 0, 0, 0, 0, time.UTC)),
		}
		token, err := jwt.Signed(signer).Claims(claims).Claims(struct {
			Nonce  string   `json:"nonce"`
			Groups []string `json:"groups"`
		}{Nonce: "test-nonce", Groups: groups}).Serialize()
		if err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		writeTestJSON(t, w, struct {
			oauth2.Token
			IDToken string `json:"id_token"`
		}{AccessToken: "test-token", TokenType: "Bearer", IDToken: token})
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	endpoint, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	client, _, err := New(t.Context(), Config{Issuer: *endpoint, ClientID: testClientID, PublicURL: *endpoint, GroupsClaim: "groups", GroupsScope: "groups"}, "/callback")
	if err != nil {
		t.Fatal(err)
	}
	identity, err := client.Exchange(t.Context(), secret.New("test-code"), secret.New("test-nonce"), secret.New("test-verifier"))
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(client.oauth.Scopes, "groups") {
		t.Fatal("groups scope missing")
	}
	if !client.AuthorizationURL(secret.New("state"), secret.New("nonce"), secret.New("verifier"), true).IsEmpty() {
		t.Fatal("registration available without provider support")
	}
	if !slices.Equal(identity.Groups, groups) {
		t.Fatalf("unexpected groups: %v", identity.Groups)
	}
	if identity.Subject != "test-user" || discoveryCalls.Load() != 2 || keyCalls.Load() != 2 || tokenCalls.Load() != 1 {
		t.Fatalf("subject = %q, requests: discovery=%d, jwks=%d, token=%d", identity.Subject, discoveryCalls.Load(), keyCalls.Load(), tokenCalls.Load())
	}
}

func TestClientLimitsDiscoveryAttempts(t *testing.T) {
	const upstreamDetail = "test-private-discovery-response"
	for _, test := range []struct{ status, attempts int }{
		{status: http.StatusServiceUnavailable, attempts: 3},
		{status: http.StatusNotFound, attempts: 1},
	} {
		t.Run(http.StatusText(test.status), func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				calls.Add(1)
				w.WriteHeader(test.status)
				_, _ = w.Write([]byte(upstreamDetail))
			}))
			t.Cleanup(server.Close)
			endpoint, err := url.Parse(server.URL)
			if err != nil {
				t.Fatal(err)
			}
			_, _, err = New(t.Context(), Config{Issuer: *endpoint, ClientID: testClientID, PublicURL: *endpoint}, "/callback")
			if err == nil || int(calls.Load()) != test.attempts {
				t.Fatalf("discovery calls = %d, want %d, error = %v", calls.Load(), test.attempts, err)
			}
			if !strings.Contains(err.Error(), "[Hidden]") || strings.Contains(err.Error(), upstreamDetail) {
				t.Fatal("discovery error did not redact the upstream response")
			}
		})
	}
}

func TestExchangeDoesNotResendAuthorizationCode(t *testing.T) {
	const upstreamDetail = "test-private-token-response"
	for _, status := range []int{http.StatusServiceUnavailable, http.StatusTemporaryRedirect} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			var tokenCalls atomic.Int32
			mux := http.NewServeMux()
			mux.HandleFunc("GET "+discoveryPath, func(w http.ResponseWriter, r *http.Request) { writeDiscovery(t, w, r) })
			mux.HandleFunc("POST /token", func(w http.ResponseWriter, r *http.Request) {
				tokenCalls.Add(1)
				id, clientSecret, ok := r.BasicAuth()
				if !ok || id != testClientID || clientSecret != "test-secret" {
					t.Error("expected HTTP Basic client authentication")
				}
				w.Header().Set("Location", "/token")
				w.WriteHeader(status)
				_, _ = w.Write([]byte(upstreamDetail))
			})
			server := httptest.NewServer(mux)
			t.Cleanup(server.Close)
			endpoint, err := url.Parse(server.URL)
			if err != nil {
				t.Fatal(err)
			}
			config := Config{
				Issuer:       *endpoint,
				ClientID:     testClientID,
				ClientSecret: secret.New("test-secret"),
				PublicURL:    *endpoint,
			}
			client, _, err := New(t.Context(), config, "/callback")
			if err != nil {
				t.Fatal(err)
			}
			_, err = client.Exchange(t.Context(), secret.New("test-code"), secret.New("test-nonce"), secret.New("test-verifier"))
			if err == nil || tokenCalls.Load() != 1 {
				t.Fatalf("token calls = %d, want 1, error = %v", tokenCalls.Load(), err)
			}
			if !strings.Contains(err.Error(), "[Hidden]") || strings.Contains(err.Error(), upstreamDetail) {
				t.Fatal("token exchange error did not redact the upstream response")
			}
		})
	}
}

func writeDiscovery(t *testing.T, w http.ResponseWriter, r *http.Request) {
	t.Helper()
	issuer := "http://" + r.Host
	writeTestJSON(t, w, oidcsdk.ProviderConfig{
		IssuerURL:  issuer,
		AuthURL:    issuer + "/authorize",
		TokenURL:   issuer + "/token",
		JWKSURL:    issuer + "/jwks",
		Algorithms: []string{string(jose.EdDSA)},
	})
}

func writeTestJSON[T any](t *testing.T, w http.ResponseWriter, value T) {
	t.Helper()
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(value); err != nil {
		t.Error(err)
	}
}
