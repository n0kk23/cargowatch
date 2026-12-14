package postgres

import (
	"context"
	"encoding/json"

	"cargowatch/internal/account"
	"cargowatch/internal/postgres/queries"
)

func (s *AccountStore) ListRolePermissions(ctx context.Context) ([]account.RolePermissions, error) {
	rows, err := s.queries.ListRolePermissions(ctx)
	if err != nil {
		return nil, err
	}

	policies := make([]account.RolePermissions, 0, len(rows))
	for _, row := range rows {
		policy := account.RolePermissions{Role: account.Role(row.Role)}
		if err := json.Unmarshal(row.Permissions, &policy.Permissions); err != nil {
			return nil, err
		}
		policies = append(policies, policy)
	}
	return policies, nil
}

func (s *AccountStore) ReplaceRolePermissions(ctx context.Context, policy account.RolePermissions) error {
	data, err := json.Marshal(policy.Permissions)
	if err != nil {
		return err
	}
	return s.queries.ReplaceRolePermissions(ctx, queries.ReplaceRolePermissionsParams{Role: string(policy.Role), Permissions: data})
}
