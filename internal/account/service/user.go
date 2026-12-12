package service

import (
	"context"
	"time"

	"cargowatch/internal/account"
	"cargowatch/internal/secret"
)

const currentUserTimeout = 2 * time.Second

type ProfileReader interface {
	Profile(context.Context, secret.Secret) (account.Profile, error)
}

// UserProvider resolves the user of one request from its session.
type UserProvider struct {
	ctx      context.Context
	profiles ProfileReader
	session  secret.Secret
}

func NewUserProvider(ctx context.Context, profiles ProfileReader, session secret.Secret) UserProvider {
	return UserProvider{ctx: ctx, profiles: profiles, session: session}
}

func (p UserProvider) GetCurrentUser() (account.Profile, error) {
	ctx, cancel := context.WithTimeout(p.ctx, currentUserTimeout)
	defer cancel()
	return p.profiles.Profile(ctx, p.session)
}
