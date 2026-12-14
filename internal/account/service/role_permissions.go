package service

import (
	"context"
	"time"

	"cargowatch/internal/account"
)

type RolePermissionStore interface {
	ListRolePermissions(context.Context) ([]account.RolePermissions, error)
	ReplaceRolePermissions(context.Context, account.RolePermissions) error
}

type RolePermissions struct {
	store   RolePermissionStore
	timeout time.Duration
}

func NewRolePermissions(store RolePermissionStore, timeout time.Duration) *RolePermissions {
	return &RolePermissions{store: store, timeout: timeout}
}

func (s *RolePermissions) List(ctx context.Context) ([]account.RolePermissions, error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	overrides, err := s.store.ListRolePermissions(ctx)
	if err != nil {
		return nil, err
	}

	roles := []account.Role{account.InstallationAdmin, account.ClusterOperator, account.ClusterReader}
	policies := make([]account.RolePermissions, 0, len(roles))
	for _, role := range roles {
		policy := account.RolePermissions{Role: role, Permissions: account.DefaultRolePermissions(role)}
		for _, override := range overrides {
			if override.Role == role {
				policy = override
				break
			}
		}
		policies = append(policies, policy)
	}
	return policies, nil
}

func (s *RolePermissions) Replace(ctx context.Context, policy account.RolePermissions) error {
	if err := policy.Validate(); err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	return s.store.ReplaceRolePermissions(ctx, policy)
}
