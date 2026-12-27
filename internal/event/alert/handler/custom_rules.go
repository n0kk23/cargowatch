package handler

import (
	"context"
	"errors"
	"net/http"
	"uuid"

	"cargowatch/internal/cluster"
	"cargowatch/internal/detection"
	"cargowatch/internal/httpx"
)

type CustomDetectionRules interface {
	List(context.Context, uuid.UUID) ([]detection.ManagedRule, error)
	Write(context.Context, uuid.UUID, detection.ManagedRule) (detection.ManagedRule, error)
}

func ListCustomDetectionRules(rules CustomDetectionRules) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		scope := httpx.EventScopeFrom(r.Context())
		list, err := rules.List(r.Context(), scope.ClusterID)
		if err != nil {
			writeCustomDetectionRuleError(w, err)
			return
		}

		result := make([]customDetectionRuleResponse, 0, len(list))
		for _, rule := range list {
			result = append(result, customDetectionRuleJSON(rule))
		}
		httpx.WriteJSON(w, http.StatusOK, result)
	}
}

func WriteCustomDetectionRule(rules CustomDetectionRules, create bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var body customDetectionRuleRequest
		if !decodeSettingsRequest(w, r, &body) || body.Name == "" || body.Source == "" || body.Condition == "" || body.Enabled == nil {
			httpx.WriteError(w, http.StatusBadRequest, "name, source, condition and enabled are required")
			return
		}

		var id uuid.UUID
		if !create {
			var ok bool
			id, ok = httpx.ParseUUID(r.PathValue("rule_id"))
			if !ok {
				httpx.WriteError(w, http.StatusBadRequest, "invalid detection rule ID")
				return
			}
		}
		definition := detection.ManagedRuleDefinition{
			Name:      body.Name,
			Source:    body.Source,
			Condition: body.Condition,
			Enabled:   *body.Enabled,
		}

		scope := httpx.EventScopeFrom(r.Context())
		custom, err := rules.Write(r.Context(), scope.ClusterID, detection.ManagedRule{ID: id, ManagedRuleDefinition: definition})
		if err != nil {
			writeCustomDetectionRuleError(w, err)
			return
		}
		status := http.StatusOK
		if create {
			status = http.StatusCreated
		}
		httpx.WriteJSON(w, status, customDetectionRuleJSON(custom))
	}
}

func customDetectionRuleJSON(rule detection.ManagedRule) customDetectionRuleResponse {
	return customDetectionRuleResponse{
		ID:        rule.ID,
		Name:      rule.Name,
		Source:    rule.Source,
		Condition: rule.Condition,
		Enabled:   rule.Enabled,
	}
}

func writeCustomDetectionRuleError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, cluster.ErrClusterNotFound), errors.Is(err, detection.ErrManagedRuleNotFound):
		httpx.WriteError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, detection.ErrManagedRuleExists):
		httpx.WriteError(w, http.StatusConflict, err.Error())
	default:
		if invalid, ok := errors.AsType[*detection.InvalidManagedRule](err); ok {
			httpx.WriteError(w, http.StatusBadRequest, invalid.Error())
			return
		}
		httpx.WriteError(w, http.StatusServiceUnavailable, "custom detection rules unavailable")
	}
}
