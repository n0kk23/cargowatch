package eventstore

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"time"
	"uuid"

	"cargowatch/internal/account"
	"cargowatch/internal/eventstore/queries"
)

type AccountStore struct {
	db         *ClickHouse
	issuer     string
	adminGroup string
}

func NewAccountStore(db *ClickHouse, issuer, adminGroup string) *AccountStore {
	return &AccountStore{db: db, issuer: issuer, adminGroup: adminGroup}
}

func (s *AccountStore) StartSession(ctx context.Context, identity account.Identity, hash [sha256.Size]byte, lifetime time.Duration) error {
	// A session holds the verified OIDC claims at sign-in. A name-based UUID
	// keeps the audit actor stable across sessions for the same issuer and subject.
	digest := sha256.Sum256([]byte(strconv.Itoa(len(identity.Issuer)) + ":" + identity.Issuer + identity.Subject))
	id := uuid.UUID(digest[:16])
	id[6] = (id[6] & 0x0f) | 0x80 // RFC 9562 custom UUID version
	id[8] = (id[8] & 0x3f) | 0x80 // RFC 9562 variant

	return s.db.queries.StartUserSession(ctx, queries.StartUserSessionParams{
		TokenHash:     hex.EncodeToString(hash[:]),
		UserID:        id.String(),
		Issuer:        identity.Issuer,
		Email:         identity.Email,
		EmailVerified: identity.EmailVerified,
		Name:          identity.Name,
		Groups:        identity.Groups,
		ExpiresUs:     time.Now().Add(lifetime).UnixMicro(),
	})
}

func (s *AccountStore) FindProfile(ctx context.Context, hash [sha256.Size]byte) (account.Profile, error) {
	row, err := s.db.queries.FindUserSession(ctx, queries.FindUserSessionParams{TokenHash: hex.EncodeToString(hash[:])})
	if errors.Is(err, sql.ErrNoRows) {
		return account.Profile{}, account.ErrSessionNotFound
	}
	if err != nil {
		return account.Profile{}, err
	}
	if s.issuer != "" && row.Issuer != s.issuer {
		return account.Profile{}, account.ErrSessionNotFound
	}

	id, err := uuid.Parse(row.UserID)
	if err != nil {
		return account.Profile{}, err
	}
	bindings, err := s.ListRoleBindings(ctx, row.Issuer)
	if err != nil {
		return account.Profile{}, err
	}
	policies, err := s.ListRolePermissions(ctx)
	if err != nil {
		return account.Profile{}, err
	}

	profile := account.Profile{
		ID:              id,
		Email:           row.Email,
		EmailVerified:   row.EmailVerified,
		Name:            row.Name,
		RolePermissions: make(map[account.Role][]account.Permission, len(policies)),
	}
	for _, binding := range bindings {
		if slices.Contains(row.Groups, binding.Group) {
			profile.Grants = append(profile.Grants, binding.Grant)
		}
	}
	for _, policy := range policies {
		profile.RolePermissions[policy.Role] = policy.Permissions
	}
	if s.issuer == row.Issuer && s.adminGroup != "" && slices.Contains(row.Groups, s.adminGroup) {
		if !profile.Can(account.ManageAccess, account.Scope{}) {
			profile.Grants = append(profile.Grants, account.Grant{Role: account.InstallationAdmin})
		}
		profile.ConfiguredAdmin = true
	}
	return profile, nil
}

func (s *AccountStore) EndSession(ctx context.Context, hash [sha256.Size]byte) error {
	return s.db.queries.EndUserSession(ctx, queries.EndUserSessionParams{TokenHash: hex.EncodeToString(hash[:])})
}

func (s *AccountStore) Check(ctx context.Context) error {
	return s.db.queries.CheckAccounts(ctx)
}

func (s *AccountStore) GrantRole(ctx context.Context, issuer string, binding account.RoleBinding) error {
	if err := s.db.registryWrites.Acquire(ctx, 1); err != nil {
		return err
	}
	defer s.db.registryWrites.Release(1)

	if binding.ClusterID != nil {
		if _, err := s.db.findCluster(ctx, *binding.ClusterID); err != nil {
			return err
		}
	}
	return s.writeRoleBinding(ctx, issuer, binding, true)
}

func (s *AccountStore) RevokeRole(ctx context.Context, issuer string, binding account.RoleBinding) error {
	if err := s.db.registryWrites.Acquire(ctx, 1); err != nil {
		return err
	}
	defer s.db.registryWrites.Release(1)

	return s.writeRoleBinding(ctx, issuer, binding, false)
}

func (s *AccountStore) writeRoleBinding(ctx context.Context, issuer string, binding account.RoleBinding, active bool) error {
	version, err := s.db.reserveStateVersions(ctx, 1)
	if err != nil {
		return err
	}

	row := queries.WriteRoleBindingParams{
		Issuer:    issuer,
		GroupName: binding.Group,
		Role:      string(binding.Role),
		Namespace: binding.Namespace,
		Active:    active,
		Version:   version,
	}
	if binding.ClusterID != nil {
		row.ClusterID = binding.ClusterID.String()
	}
	return s.db.queries.WriteRoleBinding(ctx, row)
}

func (s *AccountStore) ListRoleBindings(ctx context.Context, issuer string) ([]account.RoleBinding, error) {
	rows, err := s.db.queries.ListRoleBindings(ctx, queries.ListRoleBindingsParams{Issuer: issuer})
	if err != nil {
		return nil, err
	}

	bindings := make([]account.RoleBinding, 0, len(rows))
	for _, row := range rows {
		grant := account.Grant{Role: account.Role(row.Role), Namespace: row.Namespace}
		if row.ClusterID != "" {
			id, err := uuid.Parse(row.ClusterID)
			if err != nil {
				return nil, err
			}
			grant.ClusterID = &id
		}
		bindings = append(bindings, account.RoleBinding{Group: row.GroupName, Grant: grant})
	}
	return bindings, nil
}

func (s *AccountStore) ListRolePermissions(ctx context.Context) ([]account.RolePermissions, error) {
	rows, err := s.db.queries.ListRolePermissions(ctx)
	if err != nil {
		return nil, err
	}

	policies := make([]account.RolePermissions, 0, len(rows))
	for _, row := range rows {
		policy := account.RolePermissions{Role: account.Role(row.Role)}
		if err := json.Unmarshal([]byte(row.Permissions), &policy.Permissions); err != nil {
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

	version, err := s.db.reserveStateVersions(ctx, 1)
	if err != nil {
		return err
	}

	return s.db.queries.ReplaceRolePermissions(ctx, queries.ReplaceRolePermissionsParams{Role: string(policy.Role), Permissions: string(data), Version: version})
}
