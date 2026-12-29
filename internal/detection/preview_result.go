package detection

import "encoding/json"

type PreviewResult struct {
	Scanned          int
	Matched          int
	EvaluationErrors int
	Truncated        bool
	ByNamespace      map[string]int
	Examples         []PreviewExample
}

type PreviewExample struct {
	Namespace string
	EventKey  json.RawMessage
	Event     json.RawMessage
}
