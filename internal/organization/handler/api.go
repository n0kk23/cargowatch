package handler

import (
	"context"
	"net/http"
	"time"

	"cargowatch/internal/httpx"
	"cargowatch/internal/organization"
)

type Creator interface {
	CreateOrganization(context.Context) (organization.Organization, error)
}

func Create(creator Creator) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()

		created, err := creator.CreateOrganization(ctx)
		if err != nil {
			httpx.WriteError(w, http.StatusServiceUnavailable, "organization store unavailable")
			return
		}
		httpx.WriteJSON(w, http.StatusCreated, created)
	}
}
