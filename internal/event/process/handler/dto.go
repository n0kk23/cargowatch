package handler

import "cargowatch/internal/event/process/tetragon"

type IngestResponse struct {
	Accepted int                  `json:"accepted"`
	Filtered int                  `json:"filtered"`
	Rejected []tetragon.Rejection `json:"rejected"`
}
