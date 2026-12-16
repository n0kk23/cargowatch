package event

import "errors"

var ErrInvalidPayload = errors.New("invalid event payload")

// ErrDetectionEvaluation marks a batch whose valid alerts were persisted but
// whose rule or event key errors need operator review.
var ErrDetectionEvaluation = errors.New("detection evaluation failed")
