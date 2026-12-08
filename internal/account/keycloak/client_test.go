package keycloak

import (
	"net/url"
	"testing"

	"golang.org/x/oauth2"
)

func TestAuthorizationURLAllowsExistingKeycloakSession(t *testing.T) {
	client := &Client{oauth: oauth2.Config{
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
			target, err := url.Parse(client.AuthorizationURL("state", "nonce", verifier, test.register))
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
