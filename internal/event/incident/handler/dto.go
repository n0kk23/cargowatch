package handler

import (
	"uuid"

	"cargowatch/internal/event/incident"
)

type UpdateRequest struct {
	Revision uuid.UUID `json:"revision"`
	incident.Edit
}
