package alert

// Notification is the routing data needed for a notification. Raw event keys and
// evidence stay in CargoWatch.
type Notification struct {
	ID         string
	ClusterID  string
	OccurredUS int64
	Source     string
	RuleID     string
	Namespace  string
	Channel    string
}
