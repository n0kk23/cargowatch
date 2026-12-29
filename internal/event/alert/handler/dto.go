package handler

import (
	"encoding/json"
	"time"
	"uuid"

	"cargowatch/internal/detection"
	"cargowatch/internal/event/alert"
)

type statusRequest struct {
	Status alert.Status `json:"status"`
}

type enabledRequest struct {
	Enabled *bool `json:"enabled"`
}

type detectionModeResponse struct {
	Enabled bool `json:"enabled"`
}

type ruleSettingResponse struct {
	ID           string           `json:"id"`
	Name         string           `json:"name,omitempty"`
	Source       detection.Source `json:"source"`
	Enabled      bool             `json:"enabled"`
	Configurable bool             `json:"configurable"`
}

type alertRouteRequest struct {
	RuleID  string `json:"ruleId"`
	Channel string `json:"channel"`
}

type alertRouteResponse struct {
	ID      uuid.UUID `json:"id"`
	RuleID  string    `json:"ruleId"`
	Channel string    `json:"channel"`
	From    time.Time `json:"from"`
}

type customDetectionRuleRequest struct {
	Name      string           `json:"name"`
	Source    detection.Source `json:"source"`
	Condition string           `json:"condition"`
	Enabled   *bool            `json:"enabled"`
}

type customDetectionRuleResponse struct {
	ID        uuid.UUID        `json:"id"`
	Name      string           `json:"name"`
	Source    detection.Source `json:"source"`
	Condition string           `json:"condition"`
	Enabled   bool             `json:"enabled"`
}

type detectionPreviewRequest struct {
	Source    detection.Source `json:"source"`
	Condition string           `json:"condition"`
	From      time.Time        `json:"from"`
	Through   time.Time        `json:"through"`
}

type detectionPreviewResponse struct {
	Scanned          int                       `json:"scanned"`
	Matched          int                       `json:"matched"`
	EvaluationErrors int                       `json:"evaluationErrors"`
	Truncated        bool                      `json:"truncated"`
	ByNamespace      map[string]int            `json:"byNamespace"`
	Examples         []detectionPreviewExample `json:"examples"`
}

type detectionPreviewExample struct {
	Namespace string          `json:"namespace"`
	EventKey  json.RawMessage `json:"eventKey"`
	Event     json.RawMessage `json:"event"`
}
