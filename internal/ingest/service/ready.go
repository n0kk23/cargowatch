package service

type ReadyReport struct {
	NodeName              string
	Source                Source
	AgentVersion          string
	ReportIntervalSeconds int32
	Diagnostics           *CollectorDiagnostics
}

type CollectorDiagnostics struct {
	QueueBytes            int64
	QueueBatches          int64
	UnacknowledgedSeconds *int64
	DiscardedRecords      *int64
}
