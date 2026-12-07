package service

import "cargowatch/internal/event/process/tetragon"

type IngestResult struct {
	Accepted int
	Filtered int
	Rejected []tetragon.Rejection
}
