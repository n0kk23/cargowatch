package handler

import (
	"context"
	"errors"
	"net/http"

	"cargowatch/internal/account"
	"cargowatch/internal/account/service"
	"cargowatch/internal/httpx"
)

type currentUserKey struct{}

func CurrentUser(ctx context.Context) account.Profile {
	profile, _ := ctx.Value(currentUserKey{}).(account.Profile)
	return profile
}

func (h *Handler) RequireUser(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		provider := service.NewUserProvider(r.Context(), h.sessions, h.readCookie(r, sessionCookie))
		user, err := provider.GetCurrentUser()
		switch {
		case errors.Is(err, account.ErrSessionNotFound):
			httpx.WriteError(w, http.StatusUnauthorized, "sign-in required")
		case err != nil:
			httpx.WriteError(w, http.StatusServiceUnavailable, "account store unavailable")
		default:
			next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), currentUserKey{}, user)))
		}
	})
}
