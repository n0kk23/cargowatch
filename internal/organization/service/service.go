package service

import (
	"context"
	"time"

	"cargowatch/internal/organization"
)

type Store interface {
	CreateOrganization(context.Context) (organization.Organization, error)
}

type Service struct {
	store Store
}

func New(store Store) *Service {
	return &Service{store: store}
}

func (s *Service) CreateOrganization(ctx context.Context) (organization.Organization, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return s.store.CreateOrganization(ctx)
}
