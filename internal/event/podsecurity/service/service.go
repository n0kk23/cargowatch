package service

import (
	"context"
	"time"
	"uuid"

	"k8s.io/apimachinery/pkg/util/validation"

	"cargowatch/internal/event"
	"cargowatch/internal/event/podsecurity"
)

type Store interface {
	InsertPodSecurity(context.Context, podsecurity.Event) error
	ListPodSecurity(context.Context, podsecurity.Query) ([]podsecurity.Event, error)
}

type Service struct {
	store   Store
	timeout time.Duration
}

func New(store Store, timeout time.Duration) *Service {
	return &Service{store: store, timeout: timeout}
}

func (s *Service) Ingest(ctx context.Context, clusterID, id uuid.UUID, observation podsecurity.Observation) error {
	if clusterID == uuid.Nil() || id == uuid.Nil() || observation.PodUID == "" || observation.ObservedAt.IsZero() ||
		len(validation.IsDNS1123Label(observation.Namespace)) != 0 ||
		len(validation.IsDNS1123Subdomain(observation.Pod)) != 0 ||
		len(validation.IsDNS1123Subdomain(observation.Node)) != 0 ||
		len(observation.Added)+len(observation.Removed) == 0 ||
		(observation.Initial && len(observation.Removed) != 0) {
		return event.ErrInvalidPayload
	}

	for _, findings := range [][]podsecurity.Finding{observation.Added, observation.Removed} {
		for _, finding := range findings {
			if !validFinding(finding) {
				return event.ErrInvalidPayload
			}
		}
	}

	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	return s.store.InsertPodSecurity(ctx, podsecurity.Event{ID: id, ClusterID: clusterID, Observation: observation})
}

func (s *Service) List(ctx context.Context, query podsecurity.Query) (event.Page[podsecurity.Event, podsecurity.Key], error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	limit := query.Limit
	query.Limit++
	events, err := s.store.ListPodSecurity(ctx, query)
	if err != nil {
		return event.Page[podsecurity.Event, podsecurity.Key]{}, err
	}
	return event.PageFrom(events, limit, podsecurity.Event.CursorKey), nil
}

func validFinding(finding podsecurity.Finding) bool {
	switch finding.Field {
	case podsecurity.HostNetwork, podsecurity.HostPID, podsecurity.HostIPC:
		return finding.Name == nil && finding.Path == nil && finding.ContainerKind == nil
	case podsecurity.HostPath:
		return finding.Name != nil && len(validation.IsDNS1123Label(*finding.Name)) == 0 &&
			finding.Path != nil && *finding.Path != "" && finding.ContainerKind == nil
	case podsecurity.Privileged, podsecurity.EphemeralContainer:
		if finding.Name == nil || len(validation.IsDNS1123Label(*finding.Name)) != 0 ||
			finding.Path != nil || finding.ContainerKind == nil {
			return false
		}
		switch *finding.ContainerKind {
		case podsecurity.Ephemeral:
			return true
		case podsecurity.App, podsecurity.Init:
			return finding.Field == podsecurity.Privileged
		}
	}
	return false
}
