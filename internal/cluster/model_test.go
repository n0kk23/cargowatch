package cluster

import (
	"testing"
	"time"
)

func TestReportStale(t *testing.T) {
	const reportIntervalSeconds = 5
	reportedAt := time.Date(2026, time.December, 15, 0, 0, 0, 123, time.UTC)
	source := AgentSource{ReportedAt: reportedAt, ReportIntervalSeconds: reportIntervalSeconds}

	for _, scenario := range []struct {
		name      string
		intervals int32
		deadline  time.Time
	}{
		{name: "default", deadline: reportedAt.Add(2 * reportIntervalSeconds * time.Second)},
		{name: "configured", intervals: 1, deadline: reportedAt.Add(reportIntervalSeconds * time.Second)},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			if source.ReportStale(scenario.deadline.Add(-time.Nanosecond), scenario.intervals) {
				t.Fatal("report is stale before the deadline")
			}
			if !source.ReportStale(scenario.deadline, scenario.intervals) {
				t.Fatal("report is fresh at the deadline")
			}
		})
	}
}
