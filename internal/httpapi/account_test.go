package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"uuid"

	"cargowatch/internal/account"
	accounthandler "cargowatch/internal/account/handler"
	"cargowatch/internal/secret"
)

func TestBrowserRegistrationAndSession(t *testing.T) {
	identity := &testIdentityProvider{}
	sessions := &testSessions{}
	handler := New(Config{Accounts: accounthandler.New(identity, sessions, true), RegistryAuth: RegistryAuthStub{}})
	request := func(method, path string, cookie *http.Cookie, crossSite bool) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest(method, "https://cargo.example"+path, nil)
		if cookie != nil {
			r.AddCookie(cookie)
		}
		if crossSite {
			r.Header.Set("Sec-Fetch-Site", "cross-site")
		}
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, r)
		return response
	}
	if got := request(http.MethodGet, "/v1/me", nil, false).Code; got != http.StatusUnauthorized {
		t.Fatalf("anonymous profile status = %d", got)
	}
	registration := request(http.MethodGet, "/auth/register", nil, false)
	if registration.Code != http.StatusSeeOther || !identity.register || identity.state.IsEmpty() ||
		identity.nonce.IsEmpty() || identity.verifier.IsEmpty() || registration.Header().Get("Location") != "https://login.example/register" {
		t.Fatalf("unexpected registration response: %d %v", registration.Code, registration.Header())
	}
	cookies := registration.Result().Cookies()
	if len(cookies) != 1 || cookies[0].Name != "__Host-cargowatch_login" || !cookies[0].Secure || !cookies[0].HttpOnly ||
		cookies[0].SameSite != http.SameSiteLaxMode || cookies[0].MaxAge <= 0 {
		t.Fatalf("unexpected login cookie: %v", cookies)
	}
	invalid := request(http.MethodGet, accounthandler.CallbackPath+"?code=code&state=wrong", cookies[0], false)
	if invalid.Code != http.StatusBadRequest || identity.exchanged {
		t.Fatalf("invalid state reached exchange: %d, exchanged=%v", invalid.Code, identity.exchanged)
	}
	callback := request(http.MethodGet, accounthandler.CallbackPath+"?code=code&state="+url.QueryEscape(identity.state.Reveal()), cookies[0], false)
	if callback.Code != http.StatusSeeOther || callback.Header().Get("Location") != "/v1/me" || !identity.exchanged {
		t.Fatalf("unexpected callback: %d %v", callback.Code, callback.Header())
	}
	var session *http.Cookie
	for _, cookie := range callback.Result().Cookies() {
		if cookie.Name == "__Host-cargowatch_session" {
			session = cookie
		}
	}
	if session == nil || !session.Secure || !session.HttpOnly {
		t.Fatalf("unexpected session cookie: %v", session)
	}
	profile := request(http.MethodGet, "/v1/me", session, false)
	var body struct {
		ID    uuid.UUID `json:"id"`
		Email string    `json:"email"`
	}
	if err := json.Unmarshal(profile.Body.Bytes(), &body); err != nil || profile.Code != http.StatusOK ||
		body.ID != testProfileID || body.Email != "user@example.test" {
		t.Fatalf("unexpected profile: %d %s", profile.Code, profile.Body)
	}
	if got := request(http.MethodGet, testAPIPath+"/events?cluster_id="+testClusterID, session, false).Code; got != http.StatusForbidden {
		t.Fatalf("profile without operator permissions can reach events: %d", got)
	}
	if got := request(http.MethodPost, testAPIPath+"/clusters", session, false).Code; got != http.StatusForbidden {
		t.Fatalf("profile without admin permissions can reach cluster registration: %d", got)
	}
	if got := request(http.MethodPost, "/auth/logout", session, true).Code; got != http.StatusForbidden || !sessions.active {
		t.Fatalf("unexpected cross-origin logout: %d, active=%v", got, sessions.active)
	}
	if got := request(http.MethodPost, "/auth/logout", session, false).Code; got != http.StatusNoContent {
		t.Fatalf("logout status = %d", got)
	}
	if got := request(http.MethodGet, "/v1/me", session, false).Code; got != http.StatusUnauthorized {
		t.Fatalf("old session remained valid: %d", got)
	}
}

var testProfileID = uuid.MustParse("00000000-0000-0000-0000-000000000007")

type testIdentityProvider struct {
	state, nonce, verifier secret.Secret
	register, exchanged    bool
}

func (p *testIdentityProvider) AuthorizationURL(state, nonce, verifier secret.Secret, register bool) secret.Secret {
	p.state, p.nonce, p.verifier, p.register = state, nonce, verifier, register
	return secret.New("https://login.example/register")
}

func (p *testIdentityProvider) Exchange(_ context.Context, code, nonce, verifier secret.Secret) (account.Identity, error) {
	p.exchanged = true
	if code.Reveal() != "code" || nonce.Reveal() != p.nonce.Reveal() || verifier.Reveal() != p.verifier.Reveal() {
		return account.Identity{}, account.ErrSessionNotFound
	}
	return account.Identity{Issuer: "https://login.example", Subject: "first", Email: "user@example.test"}, nil
}

type testSessions struct {
	active bool
	grants []account.Grant
}

func (s *testSessions) SignIn(_ context.Context, identity account.Identity) (secret.Secret, error) {
	s.active = identity.Subject == "first"
	return secret.New("token"), nil
}

func (s *testSessions) Profile(_ context.Context, token secret.Secret) (account.Profile, error) {
	if !s.active || token.Reveal() != "token" {
		return account.Profile{}, account.ErrSessionNotFound
	}
	return account.Profile{ID: testProfileID, Email: "user@example.test", Grants: s.grants}, nil
}

func (s *testSessions) SignOut(_ context.Context, token secret.Secret) error {
	if token.Reveal() == "token" {
		s.active = false
	}
	return nil
}
