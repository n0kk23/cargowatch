package keycloak

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/hashicorp/go-retryablehttp"
	"golang.org/x/oauth2"

	"cargowatch/internal/account"
)

type Config struct {
	Issuer       string
	ClientID     string
	ClientSecret string
	PublicURL    string
}

type Client struct {
	oauth     oauth2.Config
	verifier  *oidc.IDTokenVerifier
	tokenHTTP *http.Client
}

func New(ctx context.Context, config Config, callbackPath string) (*Client, bool, error) {
	issuer, err := parseURL(config.Issuer)
	if err != nil {
		return nil, false, errors.New("invalid CARGOWATCH_OIDC_ISSUER")
	}
	public, err := parseURL(config.PublicURL)
	if err != nil || (public.Path != "" && public.Path != "/") {
		return nil, false, errors.New("CARGOWATCH_PUBLIC_URL must be the public site origin")
	}
	if config.ClientID == "" {
		return nil, false, errors.New("CARGOWATCH_OIDC_CLIENT_ID is required")
	}

	const requestTimeout = 5 * time.Second
	retries := retryablehttp.NewClient()
	retries.RetryMax = 2
	retries.RetryWaitMin = 100 * time.Millisecond
	retries.RetryWaitMax = 500 * time.Millisecond
	retries.Logger = nil
	retries.ErrorHandler = retryablehttp.PassthroughErrorHandler
	metadataHTTP := retries.StandardClient()
	metadataHTTP.Timeout = requestTimeout
	provider, err := oidc.NewProvider(oidc.ClientContext(ctx, metadataHTTP), issuer.String())
	if err != nil {
		return nil, false, err
	}

	// OAuth2 auth-style probing can exchange the same code twice after an error.
	endpoint := provider.Endpoint()
	endpoint.AuthStyle = oauth2.AuthStyleInHeader
	if config.ClientSecret == "" {
		endpoint.AuthStyle = oauth2.AuthStyleInParams
	}
	tokenHTTP := &http.Client{
		Timeout: requestTimeout,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	secure := public.Scheme == "https"
	public.Path, public.RawPath = callbackPath, ""
	return &Client{
		oauth: oauth2.Config{
			ClientID:     config.ClientID,
			ClientSecret: config.ClientSecret,
			RedirectURL:  public.String(),
			Endpoint:     endpoint,
			Scopes:       []string{oidc.ScopeOpenID, "profile", "email"},
		},
		verifier:  provider.Verifier(&oidc.Config{ClientID: config.ClientID}),
		tokenHTTP: tokenHTTP,
	}, secure, nil
}

func (c *Client) AuthorizationURL(state, nonce, verifier string, register bool) string {
	options := []oauth2.AuthCodeOption{oauth2.S256ChallengeOption(verifier), oidc.Nonce(nonce)}
	if register {
		options = append(options, oauth2.SetAuthURLParam("prompt", "create"))
	}

	return c.oauth.AuthCodeURL(state, options...)
}

func (c *Client) Exchange(ctx context.Context, code, nonce, verifier string) (account.Identity, error) {
	ctx = oidc.ClientContext(ctx, c.tokenHTTP)
	tokens, err := c.oauth.Exchange(ctx, code, oauth2.VerifierOption(verifier))
	if err != nil {
		return account.Identity{}, err
	}
	raw, ok := tokens.Extra("id_token").(string)
	if !ok || raw == "" {
		return account.Identity{}, errors.New("missing ID token")
	}
	verified, err := c.verifier.Verify(ctx, raw)
	if err != nil {
		return account.Identity{}, err
	}
	if verified.Subject == "" || verified.Nonce != nonce {
		return account.Identity{}, errors.New("invalid ID token subject or nonce")
	}

	var claims struct {
		Email         string `json:"email"`
		EmailVerified bool   `json:"email_verified"`
		Name          string `json:"name"`
	}
	if err := verified.Claims(&claims); err != nil {
		return account.Identity{}, err
	}
	return account.Identity{
		Issuer:        verified.Issuer,
		Subject:       verified.Subject,
		Email:         claims.Email,
		EmailVerified: claims.EmailVerified,
		Name:          claims.Name,
	}, nil
}

func parseURL(raw string) (*url.URL, error) {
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
