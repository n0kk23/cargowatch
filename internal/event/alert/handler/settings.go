package handler

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"uuid"

	"cargowatch/internal/account"
	"cargowatch/internal/cluster"
	"cargowatch/internal/event/alert"
	"cargowatch/internal/httpx"
)

const settingsRequestBytes = 4_096 // maximum settings request body in bytes

type Settings interface {
	Channels() []string
	ListRules(context.Context, uuid.UUID) ([]alert.RuleSetting, error)
	SetRule(context.Context, uuid.UUID, string, bool) error
	ListRoutes(context.Context, account.Scope) ([]alert.Route, error)
	CreateRoute(context.Context, account.Scope, string, string) (alert.Route, error)
	DeleteRoute(context.Context, account.Scope, uuid.UUID) error
}

func ListRules(settings Settings) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		scope := httpx.EventScopeFrom(r.Context())
		if scope.Namespace != "" {
			httpx.WriteError(w, http.StatusBadRequest, "detection settings apply to the whole cluster")
			return
		}
		rules, err := settings.ListRules(r.Context(), scope.ClusterID)
		if err != nil {
			writeSettingsError(w, err)
			return
		}
		result := make([]ruleSettingResponse, 0, len(rules))
		for _, rule := range rules {
			result = append(result, ruleSettingResponse(rule))
		}
		httpx.WriteJSON(w, http.StatusOK, result)
	}
}

func SetRule(settings Settings) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		scope := httpx.EventScopeFrom(r.Context())
		if scope.Namespace != "" {
			httpx.WriteError(w, http.StatusBadRequest, "detection settings apply to the whole cluster")
			return
		}
		var body ruleSettingRequest
		if !decodeSettingsRequest(w, r, &body) || body.Enabled == nil {
			httpx.WriteError(w, http.StatusBadRequest, "enabled is required")
			return
		}
		if err := settings.SetRule(r.Context(), scope.ClusterID, r.PathValue("rule_id"), *body.Enabled); err != nil {
			writeSettingsError(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

func ListAlertChannels(settings Settings) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		httpx.WriteJSON(w, http.StatusOK, settings.Channels())
	}
}

func ListAlertRoutes(settings Settings) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		scope := httpx.EventScopeFrom(r.Context())
		routes, err := settings.ListRoutes(r.Context(), account.Scope{ClusterID: scope.ClusterID, Namespace: scope.Namespace})
		if err != nil {
			writeSettingsError(w, err)
			return
		}
		result := make([]alertRouteResponse, 0, len(routes))
		for _, route := range routes {
			result = append(result, alertRouteResponse(route))
		}
		httpx.WriteJSON(w, http.StatusOK, result)
	}
}

func CreateAlertRoute(settings Settings) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		scope := httpx.EventScopeFrom(r.Context())
		var body alertRouteRequest
		if !decodeSettingsRequest(w, r, &body) || body.RuleID == "" || body.Channel == "" {
			httpx.WriteError(w, http.StatusBadRequest, "ruleId and channel are required")
			return
		}
		route, err := settings.CreateRoute(r.Context(), account.Scope{ClusterID: scope.ClusterID, Namespace: scope.Namespace}, body.RuleID, body.Channel)
		if err != nil {
			writeSettingsError(w, err)
			return
		}
		httpx.WriteJSON(w, http.StatusCreated, alertRouteResponse(route))
	}
}

func DeleteAlertRoute(settings Settings) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		scope := httpx.EventScopeFrom(r.Context())
		id := r.PathValue("route_id")
		routeID, err := uuid.Parse(id)
		if err != nil || routeID == uuid.Nil() || routeID.String() != id {
			httpx.WriteError(w, http.StatusBadRequest, "invalid route ID")
			return
		}
		if err := settings.DeleteRoute(r.Context(), account.Scope{ClusterID: scope.ClusterID, Namespace: scope.Namespace}, routeID); err != nil {
			writeSettingsError(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

func decodeSettingsRequest(w http.ResponseWriter, r *http.Request, dst any) bool {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, settingsRequestBytes))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil {
		return false
	}
	var trailing json.RawMessage
	return decoder.Decode(&trailing) == io.EOF
}

func writeSettingsError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, cluster.ErrClusterNotFound), errors.Is(err, alert.ErrUnknownRule):
		httpx.WriteError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, alert.ErrFixedRule):
		httpx.WriteError(w, http.StatusConflict, err.Error())
	case errors.Is(err, alert.ErrUnknownChannel):
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
	default:
		httpx.WriteError(w, http.StatusServiceUnavailable, "alert settings unavailable")
	}
}
