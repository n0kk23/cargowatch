package postgres

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"cargowatch/internal/account"
	"cargowatch/internal/cluster"
	"cargowatch/internal/postgres/queries"
)

type AccountStore struct {
	queries    *queries.Queries
	issuer     string
	adminGroup string
}

func NewAccountStore(db *sql.DB, issuer, adminGroup string) *AccountStore {
	return &AccountStore{queries: queries.New(db), issuer: issuer, adminGroup: adminGroup}
}

func (s *AccountStore) StartSession(ctx context.Context, identity account.Identity, hash [sha256.Size]byte, lifetime time.Duration) error {
	groups, err := json.Marshal(identity.Groups)
	if err != nil {
		return err
	}
	return s.queries.StartUserSession(ctx, queries.StartUserSessionParams{
		Issuer:          identity.Issuer,
		Subject:         identity.Subject,
		Email:           identity.Email,
		EmailVerified:   identity.EmailVerified,
		Name:            identity.Name,
		TokenHash:       hash[:],
		LifetimeSeconds: int64(lifetime / time.Second),
		Groups:          groups,
	})
}

func (s *AccountStore) FindProfile(ctx context.Context, hash [sha256.Size]byte) (account.Profile, error) {
	row, err := s.queries.FindSessionProfile(ctx, queries.FindSessionProfileParams{
		Issuer: s.issuer, AdminGroup: s.adminGroup, TokenHash: hash[:],
	})
	if errors.Is(err, sql.ErrNoRows) {
		return account.Profile{}, account.ErrSessionNotFound
	}
	if err != nil {
		return account.Profile{}, err
	}

	profile := account.Profile{
		ID:            row.ID,
		Email:         row.Email,
		EmailVerified: row.EmailVerified,
		Name:          row.Name,
	}
	if err := json.Unmarshal(row.Grants, &profile.Grants); err != nil {
		return account.Profile{}, err
	}
	if err := json.Unmarshal(row.Permissions, &profile.RolePermissions); err != nil {
		return account.Profile{}, err
	}
	if row.ConfiguredAdmin && !profile.Can(account.ManageAccess, account.Scope{}) {
		profile.Grants = append(profile.Grants, account.Grant{Role: account.InstallationAdmin})
	}
	profile.ConfiguredAdmin = row.ConfiguredAdmin
	return profile, nil
}

func (s *AccountStore) EndSession(ctx context.Context, hash [sha256.Size]byte) error {
	return s.queries.EndUserSession(ctx, hash[:])
}

func (s *AccountStore) Check(ctx context.Context) error {
	return s.queries.CheckAccounts(ctx)
}

func (s *AccountStore) GrantRole(ctx context.Context, issuer string, binding account.RoleBinding) error {
	err := s.queries.GrantRole(ctx, queries.GrantRoleParams{
		Issuer:    issuer,
		GroupName: binding.Group,
		Role:      string(binding.Role),
		ClusterID: binding.ClusterID,
		Namespace: binding.Namespace,
	})
	if failure, ok := errors.AsType[*pgconn.PgError](err); ok && failure.ConstraintName == "role_bindings_cluster_id_fkey" {
		return cluster.ErrClusterNotFound
	}
	return err
}

func (s *AccountStore) RevokeRole(ctx context.Context, issuer string, binding account.RoleBinding) error {
	return s.queries.RevokeRole(ctx, queries.RevokeRoleParams{
		Issuer:    issuer,
		GroupName: binding.Group,
		Role:      string(binding.Role),
		ClusterID: binding.ClusterID,
		Namespace: binding.Namespace,
	})
}

func (s *AccountStore) ListRoleBindings(ctx context.Context, issuer string) ([]account.RoleBinding, error) {
	rows, err := s.queries.ListRoleBindings(ctx, issuer)
	if err != nil {
		return nil, err
	}

	bindings := make([]account.RoleBinding, 0, len(rows))
	for _, row := range rows {
		bindings = append(bindings, account.RoleBinding{
			Group: row.GroupName,
			Grant: account.Grant{Role: account.Role(row.Role), ClusterID: row.ClusterID, Namespace: row.Namespace},
		})
	}
	return bindings, nil
}
