package detection

import "encoding/json"

type Alert struct {
	RuleID      string
	Source      Source
	ClusterID   string
	EventTimeUS int64
	EventKey    json.RawMessage
}
