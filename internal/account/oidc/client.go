package oidc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"time"

	oidcsdk "github.com/coreos/go-oidc/v3/oidc"
	"github.com/hashicorp/go-retryablehttp"
	"golang.org/x/oauth2"

	"cargowatch/internal/account"
	"cargowatch/internal/secret"
)

const (
	requestTimeout     = 5 * time.Second
	defaultGroupsClaim = "cargowatch_groups"
	createPrompt       = "create"
)

type discoveryClaims struct {
	TokenAuthMethods []string `json:"token_endpoint_auth_methods_supported"`
	PromptValues     []string `json:"prompt_values_supported"`
}

type profileClaims struct {
	Email         string `json:"email"`
	EmailVerified bool   `json:"email_verified"`
	Name          string `json:"name"`
}

type Config struct {
	Issuer       url.URL
	ClientID     string
	ClientSecret secret.Secret
	PublicURL    url.URL
	GroupsClaim  string
	GroupsScope  string
}

type Client struct {
	oauth        oauth2.Config
	clientSecret secret.Secret
	verifier     *oidcsdk.IDTokenVerifier
	tokenHTTP    *http.Client
	groupsClaim  string
	canRegister  bool
}

func New(ctx context.Context, config Config, callbackPath string) (*Client, bool, error) {
	retries := retryablehttp.NewClient()
	retries.RetryMax = 2
	retries.RetryWaitMin = 100 * time.Millisecond
	retries.RetryWaitMax = 500 * time.Millisecond
	retries.Logger = nil
	retries.ErrorHandler = retryablehttp.PassthroughErrorHandler
	metadataHTTP := retries.StandardClient()
	metadataHTTP.Timeout = requestTimeout
	provider, err := oidcsdk.NewProvider(oidcsdk.ClientContext(ctx, metadataHTTP), config.Issuer.String())
	if err != nil {
		return nil, false, fmt.Errorf("discover OIDC provider: %w", secret.RedactError(err))
	}

	var metadata discoveryClaims
	if err := provider.Claims(&metadata); err != nil {
		return nil, false, fmt.Errorf("decode OIDC discovery: %w", secret.RedactError(err))
	}

	// OAuth2 auth-style probing can exchange the same code twice after an error.
	endpoint := provider.Endpoint()
	switch {
	case config.ClientSecret.IsEmpty():
		endpoint.AuthStyle = oauth2.AuthStyleInParams
	case len(metadata.TokenAuthMethods) == 0 || slices.Contains(metadata.TokenAuthMethods, "client_secret_basic"):
		endpoint.AuthStyle = oauth2.AuthStyleInHeader
	case slices.Contains(metadata.TokenAuthMethods, "client_secret_post"):
		endpoint.AuthStyle = oauth2.AuthStyleInParams
	default:
		return nil, false, errors.New("unsupported OIDC token endpoint client authentication")
	}
	tokenHTTP := &http.Client{
		Timeout: requestTimeout,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	scopes := []string{oidcsdk.ScopeOpenID, "profile", "email"}
	if config.GroupsScope != "" && !slices.Contains(scopes, config.GroupsScope) {
		scopes = append(scopes, config.GroupsScope)
	}
	groupsClaim := config.GroupsClaim
	if groupsClaim == "" {
		groupsClaim = defaultGroupsClaim
	}

	public := config.PublicURL
	secure := public.Scheme == "https"
	public.Path, public.RawPath = callbackPath, ""
	return &Client{
		oauth: oauth2.Config{
			ClientID:    config.ClientID,
			RedirectURL: public.String(),
			Endpoint:    endpoint,
			Scopes:      scopes,
		},
		clientSecret: config.ClientSecret,
		verifier:     provider.Verifier(&oidcsdk.Config{ClientID: config.ClientID}),
		tokenHTTP:    tokenHTTP,
		groupsClaim:  groupsClaim,
		canRegister:  slices.Contains(metadata.PromptValues, createPrompt),
	}, secure, nil
}

func (c *Client) AuthorizationURL(state, nonce, verifier secret.Secret, register bool) secret.Secret {
	options := []oauth2.AuthCodeOption{oauth2.S256ChallengeOption(verifier.Reveal()), oidcsdk.Nonce(nonce.Reveal())}
	if register {
		if !c.canRegister {
			return secret.Secret{}
		}
		options = append(options, oauth2.SetAuthURLParam("prompt", createPrompt))
	}

	return secret.New(c.oauth.AuthCodeURL(state.Reveal(), options...))
}

func (c *Client) Exchange(ctx context.Context, code, nonce, verifier secret.Secret) (account.Identity, error) {
	ctx = oidcsdk.ClientContext(ctx, c.tokenHTTP)
	config := c.oauth
	config.ClientSecret = c.clientSecret.Reveal()
	tokens, err := config.Exchange(ctx, code.Reveal(), oauth2.VerifierOption(verifier.Reveal()))
	if err != nil {
		return account.Identity{}, fmt.Errorf("exchange OIDC authorization code: %w", secret.RedactError(err))
	}
	// The OAuth SDK exposes provider-specific token fields through Extra.
	raw, ok := tokens.Extra("id_token").(string)
	if !ok || raw == "" {
		return account.Identity{}, errors.New("missing ID token")
	}
	idToken := secret.New(raw)
	verified, err := c.verifier.Verify(ctx, idToken.Reveal())
	if err != nil {
		return account.Identity{}, fmt.Errorf("verify OIDC ID token: %w", secret.RedactError(err))
	}
	if verified.Subject == "" || verified.Nonce != nonce.Reveal() {
		return account.Identity{}, errors.New("invalid ID token subject or nonce")
	}

	var claims profileClaims
	if err := verified.Claims(&claims); err != nil {
		return account.Identity{}, fmt.Errorf("decode OIDC claims: %w", secret.RedactError(err))
	}
	var claimsByName map[string]json.RawMessage
	if err := verified.Claims(&claimsByName); err != nil {
		return account.Identity{}, fmt.Errorf("decode OIDC claims: %w", secret.RedactError(err))
	}
	var groups []string
	if rawGroups, exists := claimsByName[c.groupsClaim]; exists {
		if err := json.Unmarshal(rawGroups, &groups); err != nil {
			return account.Identity{}, fmt.Errorf("decode OIDC groups claim: %w", secret.RedactError(err))
		}
	}
	return account.Identity{
		Issuer:        verified.Issuer,
		Subject:       verified.Subject,
		Email:         claims.Email,
		EmailVerified: claims.EmailVerified,
		Name:          claims.Name,
		Groups:        groups,
	}, nil
}
