package handler

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"

	"cargowatch/internal/account"
	"cargowatch/internal/cluster"
	"cargowatch/internal/httpx"
)

const maxRoleBindingBytes = 8_192 // bytes in a role binding request

type RoleBindings interface {
	List(context.Context) ([]account.RoleBinding, error)
	Grant(context.Context, account.RoleBinding) error
	Revoke(context.Context, account.RoleBinding) error
}

func ListRoleBindings(store RoleBindings) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		bindings, err := store.List(r.Context())
		if err != nil {
			httpx.WriteError(w, http.StatusServiceUnavailable, "role bindings unavailable")
			return
		}

		response := make([]roleBindingResponse, 0, len(bindings))
		for _, binding := range bindings {
			response = append(response, roleBindingResponse{
				Group:     binding.Group,
				Role:      binding.Role,
				ClusterID: binding.ClusterID,
				Namespace: binding.Namespace,
			})
		}
		httpx.WriteJSON(w, http.StatusOK, response)
	}
}

func GrantRoleBinding(store RoleBindings) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxRoleBindingBytes))
		decoder.DisallowUnknownFields()
		var input roleBindingRequest
		err := decoder.Decode(&input)
		if err == nil {
			var extra json.RawMessage
			if err = decoder.Decode(&extra); errors.Is(err, io.EOF) {
				err = nil
			} else if err == nil {
				err = account.ErrInvalidRoleBinding
			}
		}
		if err != nil {
			if _, oversized := errors.AsType[*http.MaxBytesError](err); oversized {
				httpx.WriteError(w, http.StatusRequestEntityTooLarge, "role binding request too large")
			} else {
				httpx.WriteError(w, http.StatusBadRequest, "invalid role binding request")
			}
			return
		}

		binding, err := input.roleBinding()
		if err == nil {
			err = store.Grant(r.Context(), binding)
		}
		writeRoleBindingResult(w, err)
	}
}

func RevokeRoleBinding(store RoleBindings) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		params, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil || len(params["group"]) != 1 || len(params["role"]) != 1 ||
			len(params["cluster_id"]) > 1 || len(params["namespace"]) > 1 {
			httpx.WriteError(w, http.StatusBadRequest, "invalid role binding query")
			return
		}
		for name := range params {
			switch name {
			case "group", "role", "cluster_id", "namespace":
			default:
				httpx.WriteError(w, http.StatusBadRequest, "invalid role binding query")
				return
			}
		}
		input := roleBindingRequest{
			Group:     params.Get("group"),
			Role:      account.Role(params.Get("role")),
			ClusterID: params.Get("cluster_id"),
			Namespace: params.Get("namespace"),
		}
		binding, err := input.roleBinding()
		if err == nil {
			err = store.Revoke(r.Context(), binding)
		}
		writeRoleBindingResult(w, err)
	}
}

func (input roleBindingRequest) roleBinding() (account.RoleBinding, error) {
	binding := account.RoleBinding{
		Group: input.Group,
		Grant: account.Grant{Role: input.Role, Namespace: input.Namespace},
	}
	if input.ClusterID != "" {
		id, ok := httpx.ParseClusterID(input.ClusterID)
		if !ok {
			return account.RoleBinding{}, account.ErrInvalidRoleBinding
		}
		binding.ClusterID = &id
	}
	return binding, nil
}

func writeRoleBindingResult(w http.ResponseWriter, err error) {
	switch {
	case err == nil:
		w.WriteHeader(http.StatusNoContent)
	case errors.Is(err, account.ErrInvalidRoleBinding):
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, cluster.ErrClusterNotFound):
		httpx.WriteError(w, http.StatusNotFound, "cluster not found")
	default:
		httpx.WriteError(w, http.StatusServiceUnavailable, "role bindings unavailable")
	}
}
