package handler

import (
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
