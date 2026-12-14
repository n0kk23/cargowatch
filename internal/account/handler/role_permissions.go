package handler

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"cargowatch/internal/account"
	"cargowatch/internal/httpx"
)

const maxRolePermissionsBytes = 2_048 // bytes in a role permissions request

type RolePermissions interface {
	List(context.Context) ([]account.RolePermissions, error)
	Replace(context.Context, account.RolePermissions) error
}

func ListRolePermissions(store RolePermissions) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		policies, err := store.List(r.Context())
		if err != nil {
			httpx.WriteError(w, http.StatusServiceUnavailable, "role permissions unavailable")
			return
		}
		response := make([]rolePermissionsResponse, 0, len(policies))
		for _, policy := range policies {
			response = append(response, rolePermissionsResponse{Role: policy.Role, Permissions: policy.Permissions})
		}
		httpx.WriteJSON(w, http.StatusOK, response)
	}
}

func ReplaceRolePermissions(store RolePermissions) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxRolePermissionsBytes))
		decoder.DisallowUnknownFields()
		var input rolePermissionsRequest
		err := decoder.Decode(&input)
		if err == nil {
			var trailing json.RawMessage
			switch err = decoder.Decode(&trailing); err {
			case io.EOF:
				err = nil
			case nil:
				err = account.ErrInvalidRolePermissions
			}
		}
		if err != nil {
			if _, oversized := errors.AsType[*http.MaxBytesError](err); oversized {
				httpx.WriteError(w, http.StatusRequestEntityTooLarge, "role permissions request too large")
			} else {
				httpx.WriteError(w, http.StatusBadRequest, "invalid role permissions request")
			}
			return
		}

		policy := account.RolePermissions{Role: account.Role(r.PathValue("role")), Permissions: input.Permissions}
		switch err := store.Replace(r.Context(), policy); {
		case errors.Is(err, account.ErrInvalidRolePermissions):
			httpx.WriteError(w, http.StatusBadRequest, err.Error())
		case err != nil:
			httpx.WriteError(w, http.StatusServiceUnavailable, "role permissions unavailable")
		default:
			w.WriteHeader(http.StatusNoContent)
		}
	}
}
