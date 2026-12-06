package tetragon

import "cargowatch/internal/event/process"

type RejectionReason string

const (
	InvalidEncoding RejectionReason = "invalidEncoding"
	InvalidMetadata RejectionReason = "invalidMetadata"
)

type Rejection struct {
	Line   int             `json:"line"`
	Reason RejectionReason `json:"reason"`
}

type Batch struct {
	Records  []process.Event
	Filtered int
	Rejected []Rejection
}
