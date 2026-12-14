package service

type ReadyReport struct {
	NodeName              string
	Source                Source
	AgentVersion          string
	ReportIntervalSeconds *int32
}
