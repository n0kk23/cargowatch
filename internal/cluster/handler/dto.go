package handler

import (
	"time"
	"uuid"

	"cargowatch/internal/cluster"
	ingestservice "cargowatch/internal/ingest/service"
)

type createClusterRequest struct {
	Name string `json:"name"`
}

type updateClusterRequest struct {
	IsEnabled *bool `json:"isEnabled"`
	Version   int64 `json:"version"`
}

type clusterResponse struct {
	ID                   uuid.UUID                `json:"id"`
	Name                 string                   `json:"name"`
	IsEnabled            bool                     `json:"isEnabled"`
	Status               cluster.Status           `json:"status"`
	Version              int64                    `json:"version"`
	CreatedAt            time.Time                `json:"createdAt"`
	UpdatedAt            time.Time                `json:"updatedAt"`
	FirstReadyAt         *time.Time               `json:"firstReadyAt"`
	LastProcessedBatchAt *time.Time               `json:"lastProcessedBatchAt"`
	AgentSources         []agentSourceResponse    `json:"agentSources"`
	SourceProgress       []sourceProgressResponse `json:"sourceProgress"`
}

type agentSourceResponse struct {
	AgentID               uuid.UUID            `json:"agentId"`
	NodeName              string               `json:"nodeName"`
	Source                ingestservice.Source `json:"source"`
	AgentVersion          string               `json:"agentVersion"`
	ReportedAt            time.Time            `json:"reportedAt"`
	ReportIntervalSeconds *int32               `json:"reportIntervalSeconds"`
	ReportStale           *bool                `json:"reportStale"`
}

type sourceProgressResponse struct {
	Source               ingestservice.Source `json:"source"`
	LastProcessedBatchAt time.Time            `json:"lastProcessedBatchAt"`
}

const defaultReportStaleIntervals = 2

func responseFromCluster(registered cluster.Cluster, now time.Time, staleIntervals int32) clusterResponse {
	name := registered.Name
	if name == "" {
		name = registered.ID.String()
	}
	sources := make([]agentSourceResponse, 0, len(registered.AgentSources))
	for _, source := range registered.AgentSources {
		var stale *bool
		if source.ReportIntervalSeconds != nil {
			seconds := int64(*source.ReportIntervalSeconds) * int64(staleIntervals)
			deadline := time.Unix(source.ReportedAt.Unix()+seconds, int64(source.ReportedAt.Nanosecond()))
			stale = new(!now.Before(deadline))
		}
		sources = append(sources, agentSourceResponse{
			AgentID:               source.AgentID,
			NodeName:              source.NodeName,
			Source:                source.Source,
			AgentVersion:          source.AgentVersion,
			ReportedAt:            source.ReportedAt,
			ReportIntervalSeconds: source.ReportIntervalSeconds,
			ReportStale:           stale,
		})
	}
	progress := make([]sourceProgressResponse, 0, len(registered.SourceProgress))
	for _, source := range registered.SourceProgress {
		progress = append(progress, sourceProgressResponse(source))
	}

	return clusterResponse{
		ID:                   registered.ID,
		Name:                 name,
		IsEnabled:            registered.IsEnabled,
		Status:               registered.Status(),
		Version:              registered.Version,
		CreatedAt:            registered.CreatedAt,
		UpdatedAt:            registered.UpdatedAt,
		FirstReadyAt:         registered.FirstReadyAt,
		LastProcessedBatchAt: registered.LastProcessedBatchAt,
		AgentSources:         sources,
		SourceProgress:       progress,
	}
}
