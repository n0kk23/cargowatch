package service

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"time"

	"cargowatch/internal/account"
)

type Store interface {
	StartSession(context.Context, account.Identity, [sha256.Size]byte, time.Duration) error
	FindProfile(context.Context, [sha256.Size]byte) (account.Profile, error)
	EndSession(context.Context, [sha256.Size]byte) error
}

type Service struct {
	store Store
}

func New(store Store) *Service {
	return &Service{store: store}
}

func (s *Service) SignIn(ctx context.Context, identity account.Identity) (string, error) {
	if identity.Issuer == "" || identity.Subject == "" {
		return "", errors.New("missing external identity")
	}

	session := rand.Text()
	if err := s.store.StartSession(ctx, identity, sha256.Sum256([]byte(session)), account.SessionLifetime); err != nil {
		return "", err
	}
	return session, nil
}

func (s *Service) Profile(ctx context.Context, session string) (account.Profile, error) {
	if session == "" {
		return account.Profile{}, account.ErrSessionNotFound
	}
	return s.store.FindProfile(ctx, sha256.Sum256([]byte(session)))
}

func (s *Service) SignOut(ctx context.Context, session string) error {
	if session == "" {
		return nil
	}
	return s.store.EndSession(ctx, sha256.Sum256([]byte(session)))
}
