package service

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"time"

	"cargowatch/internal/account"
	"cargowatch/internal/secret"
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

func (s *Service) SignIn(ctx context.Context, identity account.Identity) (secret.Secret, error) {
	if identity.Issuer == "" || identity.Subject == "" {
		return secret.Secret{}, errors.New("missing external identity")
	}

	session := secret.New(rand.Text())
	if err := s.store.StartSession(ctx, identity, sha256.Sum256([]byte(session.Reveal())), account.SessionLifetime); err != nil {
		return secret.Secret{}, err
	}
	return session, nil
}

func (s *Service) Profile(ctx context.Context, session secret.Secret) (account.Profile, error) {
	if session.IsEmpty() {
		return account.Profile{}, account.ErrSessionNotFound
	}
	return s.store.FindProfile(ctx, sha256.Sum256([]byte(session.Reveal())))
}

func (s *Service) SignOut(ctx context.Context, session secret.Secret) error {
	if session.IsEmpty() {
		return nil
	}
	return s.store.EndSession(ctx, sha256.Sum256([]byte(session.Reveal())))
}
