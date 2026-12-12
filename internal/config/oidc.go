package config

import (
	"errors"
	"net/url"

	"cargowatch/internal/account/keycloak"
)

type oidcEnv struct {
	Issuer       string    `env:"CARGOWATCH_OIDC_ISSUER"`
	ClientID     string    `env:"CARGOWATCH_OIDC_CLIENT_ID"`
	ClientSecret envSecret `env:"CARGOWATCH_OIDC_CLIENT_SECRET"`
	PublicURL    string    `env:"CARGOWATCH_PUBLIC_URL"`
}

func (settings oidcEnv) config() (keycloak.Config, error) {
	issuer, err := parseOIDCURL(settings.Issuer)
	if err != nil {
		return keycloak.Config{}, errors.New("invalid CARGOWATCH_OIDC_ISSUER")
	}
	public, err := parseOIDCURL(settings.PublicURL)
	if err != nil || (public.Path != "" && public.Path != "/") {
		return keycloak.Config{}, errors.New("CARGOWATCH_PUBLIC_URL must be the public site origin")
	}
	if settings.ClientID == "" {
		return keycloak.Config{}, errors.New("CARGOWATCH_OIDC_CLIENT_ID is required")
	}

	return keycloak.Config{
		Issuer:       *issuer,
		ClientID:     settings.ClientID,
		ClientSecret: settings.ClientSecret.Secret,
		PublicURL:    *public,
	}, nil
}

func parseOIDCURL(raw string) (*url.URL, error) {
	value, err := url.Parse(raw)
	if err != nil || value.Hostname() == "" || value.User != nil || value.RawQuery != "" || value.Fragment != "" || value.ForceQuery {
		return nil, errors.New("absolute URL without credentials, query or fragment required")
	}
	host := value.Hostname()
	if value.Scheme != "https" && (value.Scheme != "http" || host != "localhost" && host != "127.0.0.1" && host != "::1") {
		return nil, errors.New("HTTPS required outside loopback")
	}
	return value, nil
}
