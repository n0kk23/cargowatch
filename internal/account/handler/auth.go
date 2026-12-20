package handler

import (
	"context"
	"crypto/subtle"
	"net/http"
	"strings"
	"time"

	"golang.org/x/oauth2"

	"cargowatch/internal/account"
	"cargowatch/internal/account/service"
	"cargowatch/internal/httpx"
	"cargowatch/internal/secret"
)

const (
	CallbackPath  = "/auth/callback"
	loginCookie   = "cargowatch_login"
	sessionCookie = "cargowatch_session"
	loginLifetime = 10 * time.Minute
)

// IdentityProvider returns a verified identity or an empty authorization URL for unsupported registration.
type IdentityProvider interface {
	AuthorizationURL(state, nonce, verifier secret.Secret, register bool) secret.Secret
	Exchange(ctx context.Context, code, nonce, verifier secret.Secret) (account.Identity, error)
}

type Sessions interface {
	service.ProfileReader
	SignIn(context.Context, account.Identity) (secret.Secret, error)
	SignOut(context.Context, secret.Secret) error
}

type Handler struct {
	provider IdentityProvider
	sessions Sessions
	secure   bool
}

func New(provider IdentityProvider, sessions Sessions, secure bool) *Handler {
	return &Handler{provider: provider, sessions: sessions, secure: secure}
}

func (h *Handler) Login(w http.ResponseWriter, r *http.Request) {
	h.start(w, r, false)
}

func (h *Handler) Register(w http.ResponseWriter, r *http.Request) {
	h.start(w, r, true)
}

func (h *Handler) start(w http.ResponseWriter, r *http.Request, register bool) {
	state := secret.New(oauth2.GenerateVerifier())
	nonce := secret.New(oauth2.GenerateVerifier())
	verifier := secret.New(oauth2.GenerateVerifier())
	target := h.provider.AuthorizationURL(state, nonce, verifier, register)
	if target.IsEmpty() {
		http.NotFound(w, r)
		return
	}

	login := secret.New(strings.Join([]string{state.Reveal(), nonce.Reveal(), verifier.Reveal()}, "."))
	h.setCookie(w, loginCookie, login, int(loginLifetime/time.Second))
	w.Header().Set("Cache-Control", "no-store")
	http.Redirect(w, r, target.Reveal(), http.StatusSeeOther)
}

func (h *Handler) Callback(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Referrer-Policy", "no-referrer")
	login := h.readCookie(r, loginCookie)
	flow := strings.Split(login.Reveal(), ".")
	query := r.URL.Query()
	// Validate the cookie's state, nonce and verifier layout before indexing it.
	if len(flow) != 3 || flow[0] == "" || flow[1] == "" || flow[2] == "" ||
		subtle.ConstantTimeCompare([]byte(flow[0]), []byte(query.Get("state"))) != 1 {
		httpx.WriteError(w, http.StatusBadRequest, "invalid login state")
		return
	}
	h.setCookie(w, loginCookie, secret.Secret{}, -1)
	code := secret.New(query.Get("code"))
	if code.IsEmpty() || query.Has("error") {
		httpx.WriteError(w, http.StatusUnauthorized, "sign-in was not completed")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	identity, err := h.provider.Exchange(ctx, code, secret.New(flow[1]), secret.New(flow[2]))
	if err != nil {
		httpx.WriteError(w, http.StatusUnauthorized, "sign-in could not be verified")
		return
	}
	session, err := h.sessions.SignIn(ctx, identity)
	if err != nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, "account store unavailable")
		return
	}
	h.setCookie(w, sessionCookie, session, int(account.SessionLifetime/time.Second))
	http.Redirect(w, r, "/v1/me", http.StatusSeeOther)
}

func (h *Handler) Me(w http.ResponseWriter, r *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, currentProfileResponse(account.CurrentUser(r.Context())))
}

func (h *Handler) Logout(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := h.sessions.SignOut(ctx, h.readCookie(r, sessionCookie)); err != nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, "account store unavailable")
		return
	}

	h.setCookie(w, sessionCookie, secret.Secret{}, -1)
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusNoContent)
}

func (h *Handler) cookieName(name string) string {
	if h.secure {
		return "__Host-" + name
	}
	return name
}

func (h *Handler) setCookie(w http.ResponseWriter, name string, value secret.Secret, maxAge int) {
	http.SetCookie(w, &http.Cookie{
		Name:     h.cookieName(name),
		Value:    value.Reveal(),
		Path:     "/",
		MaxAge:   maxAge,
		HttpOnly: true,
		Secure:   h.secure,
		SameSite: http.SameSiteLaxMode,
	})
}

func (h *Handler) readCookie(r *http.Request, name string) secret.Secret {
	cookie, err := r.Cookie(h.cookieName(name))
	if err != nil {
		return secret.Secret{}
	}
	return secret.New(cookie.Value)
}
