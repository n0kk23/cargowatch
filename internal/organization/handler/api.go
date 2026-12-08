package handler

import (
	"context"
	"net/http"

	"cargowatch/internal/httpx"
	"cargowatch/internal/organization"
)

type Creator interface {
	CreateOrganization(context.Context) (organization.Organization, error)
}

func Create(creator Creator) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		created, err := creator.CreateOrganization(r.Context())
		if err != nil {
			httpx.WriteError(w, http.StatusServiceUnavailable, "organization store unavailable")
			return
		}
		httpx.WriteJSON(w, http.StatusCreated, organizationResponse(created))
	}
}
