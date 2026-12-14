package config

import (
	"errors"
	"net/url"
	"strings"
	"unicode"

	"cargowatch/internal/account/oidc"
)

type oidcEnv struct {
	Issuer       string    `env:"CARGOWATCH_OIDC_ISSUER"`
	ClientID     string    `env:"CARGOWATCH_OIDC_CLIENT_ID"`
	ClientSecret envSecret `env:"CARGOWATCH_OIDC_CLIENT_SECRET"`
	PublicURL    string    `env:"CARGOWATCH_PUBLIC_URL"`
	GroupsClaim  string    `env:"CARGOWATCH_OIDC_GROUPS_CLAIM" envDefault:"cargowatch_groups"`
	GroupsScope  string    `env:"CARGOWATCH_OIDC_GROUPS_SCOPE"`
}

func (settings oidcEnv) config() (oidc.Config, error) {
	issuer, err := parseOIDCURL(settings.Issuer)
	if err != nil {
		return oidc.Config{}, errors.New("invalid CARGOWATCH_OIDC_ISSUER")
	}
	public, err := parseOIDCURL(settings.PublicURL)
	if err != nil || (public.Path != "" && public.Path != "/") {
		return oidc.Config{}, errors.New("CARGOWATCH_PUBLIC_URL must be the public site origin")
	}
	if settings.ClientID == "" {
		return oidc.Config{}, errors.New("CARGOWATCH_OIDC_CLIENT_ID is required")
	}

	if strings.ContainsFunc(settings.GroupsClaim, unicode.IsControl) || strings.TrimSpace(settings.GroupsClaim) != settings.GroupsClaim {
		return oidc.Config{}, errors.New("invalid CARGOWATCH_OIDC_GROUPS_CLAIM")
	}
	if strings.ContainsFunc(settings.GroupsScope, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) {
		return oidc.Config{}, errors.New("invalid CARGOWATCH_OIDC_GROUPS_SCOPE")
	}

	return oidc.Config{
		Issuer:       *issuer,
		ClientID:     settings.ClientID,
		ClientSecret: settings.ClientSecret.Secret,
		PublicURL:    *public,
		GroupsClaim:  settings.GroupsClaim,
		GroupsScope:  settings.GroupsScope,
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
