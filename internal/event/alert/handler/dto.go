package handler

import "cargowatch/internal/event/alert"

type statusRequest struct {
	Status alert.Status `json:"status"`
}
