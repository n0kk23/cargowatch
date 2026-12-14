package service

import (
	"context"
	"uuid"

	"k8s.io/apimachinery/pkg/util/validation"

	"cargowatch/internal/event"
	"cargowatch/internal/event/deployment"
)

type Store interface {
	InsertDeploymentChange(context.Context, deployment.Event) error
	ListDeploymentChanges(context.Context, deployment.Query) ([]deployment.Event, error)
}

type Service struct {
	store    Store
	timeouts event.StoreTimeouts
}

func New(store Store, timeouts event.StoreTimeouts) *Service {
	return &Service{store: store, timeouts: timeouts}
}

func (s *Service) Ingest(ctx context.Context, clusterID uuid.UUID, change deployment.Transition) error {
	if clusterID == uuid.Nil() || !validTransition(change) {
		return event.ErrInvalidPayload
	}

	ctx, cancel := context.WithTimeout(ctx, s.timeouts.Write)
	defer cancel()
	return s.store.InsertDeploymentChange(ctx, deployment.Event{ClusterID: clusterID.String(), Transition: change})
}

func (s *Service) List(ctx context.Context, query deployment.Query) (event.Page[deployment.Event, deployment.Key], error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeouts.Read)
	defer cancel()

	limit := query.Limit
	query.Limit++
	events, err := s.store.ListDeploymentChanges(ctx, query)
	if err != nil {
		return event.Page[deployment.Event, deployment.Key]{}, err
	}
	return event.PageFrom(events, limit, deployment.Event.CursorKey), nil
}

func validTransition(change deployment.Transition) bool {
	if len(validation.IsDNS1123Label(change.Namespace)) != 0 ||
		len(validation.IsDNS1123Subdomain(change.Deployment)) != 0 ||
		change.DeploymentUID == "" || change.CreatedAt.IsZero() || change.ObservedAt.IsZero() ||
		change.PreviousGeneration <= 0 || change.Generation <= change.PreviousGeneration || len(change.Changes) == 0 {
		return false
	}

	for _, field := range change.Changes {
		if !validField(field) {
			return false
		}
	}
	return true
}

func validField(change deployment.Change) bool {
	if len(validation.IsDNS1123Label(change.Container)) != 0 {
		return false
	}

	switch change.Field {
	case deployment.Env:
		if len(validation.IsRelaxedEnvVarName(change.Variable)) != 0 {
			return false
		}
	case deployment.EnvFrom:
		if change.Variable != "" || len(change.Before)+len(change.After) == 0 {
			return false
		}
	default:
		return false
	}

	switch change.Kind {
	case deployment.Added:
		if len(change.Before) != 0 || (change.Field == deployment.EnvFrom && len(change.After) == 0) {
			return false
		}
	case deployment.Removed:
		if len(change.After) != 0 || (change.Field == deployment.EnvFrom && len(change.Before) == 0) {
			return false
		}
	case deployment.Modified:
		if change.Field == deployment.EnvFrom && (len(change.Before) == 0 || len(change.After) == 0) {
			return false
		}
	default:
		return false
	}

	for _, references := range [][]deployment.Reference{change.Before, change.After} {
		for _, ref := range references {
			if (ref.Kind != deployment.ConfigMap && ref.Kind != deployment.Secret) ||
				len(validation.IsDNS1123Subdomain(ref.Name)) != 0 {
				return false
			}
			if change.Field == deployment.Env {
				if ref.Prefix != "" || len(validation.IsConfigMapKey(ref.Key)) != 0 {
					return false
				}
			} else if ref.Key != "" || (ref.Prefix != "" && len(validation.IsRelaxedEnvVarName(ref.Prefix)) != 0) {
				return false
			}
		}
	}
	return true
}
