package postgres

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"time"

	"cargowatch/internal/account"
	"cargowatch/internal/postgres/queries"
)

type AccountStore struct {
	queries *queries.Queries
}

func NewAccountStore(db *sql.DB) *AccountStore {
	return &AccountStore{queries: queries.New(db)}
}

func (s *AccountStore) StartSession(ctx context.Context, identity account.Identity, hash [sha256.Size]byte, lifetime time.Duration) error {
	return s.queries.StartUserSession(ctx, queries.StartUserSessionParams{
		Issuer:          identity.Issuer,
		Subject:         identity.Subject,
		Email:           identity.Email,
		EmailVerified:   identity.EmailVerified,
		Name:            identity.Name,
		TokenHash:       hash[:],
		LifetimeSeconds: int64(lifetime / time.Second),
	})
}

func (s *AccountStore) FindProfile(ctx context.Context, hash [sha256.Size]byte) (account.Profile, error) {
	row, err := s.queries.FindSessionProfile(ctx, hash[:])
	if errors.Is(err, sql.ErrNoRows) {
		return account.Profile{}, account.ErrSessionNotFound
	}
	return account.Profile(row), err
}

func (s *AccountStore) EndSession(ctx context.Context, hash [sha256.Size]byte) error {
	return s.queries.EndUserSession(ctx, hash[:])
}

func (s *AccountStore) Check(ctx context.Context) error {
	return s.queries.CheckAccounts(ctx)
}
