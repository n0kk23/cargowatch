package service

import (
	"context"
	"fmt"
	"time"

	"cargowatch/internal/account"
)

type RoleBindingStore interface {
	ListRoleBindings(context.Context, string) ([]account.RoleBinding, error)
	GrantRole(context.Context, string, account.RoleBinding) error
	RevokeRole(context.Context, string, account.RoleBinding) error
}

type RoleBindings struct {
	store   RoleBindingStore
	issuer  string
	timeout time.Duration
}

func NewRoleBindings(store RoleBindingStore, issuer string, timeout time.Duration) *RoleBindings {
	return &RoleBindings{store: store, issuer: issuer, timeout: timeout}
}

func (s *RoleBindings) List(ctx context.Context) ([]account.RoleBinding, error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	return s.store.ListRoleBindings(ctx, s.issuer)
}

func (s *RoleBindings) Grant(ctx context.Context, binding account.RoleBinding) error {
	if err := binding.Validate(); err != nil {
		return fmt.Errorf("%w: %w", account.ErrInvalidRoleBinding, err)
	}

	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	return s.store.GrantRole(ctx, s.issuer, binding)
}

func (s *RoleBindings) Revoke(ctx context.Context, binding account.RoleBinding) error {
	if err := binding.Validate(); err != nil {
		return fmt.Errorf("%w: %w", account.ErrInvalidRoleBinding, err)
	}

	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	return s.store.RevokeRole(ctx, s.issuer, binding)
}
