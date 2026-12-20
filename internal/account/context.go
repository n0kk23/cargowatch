package account

import "context"

type currentUserKey struct{}

func WithCurrentUser(ctx context.Context, user Profile) context.Context {
	return context.WithValue(ctx, currentUserKey{}, user)
}

func CurrentUser(ctx context.Context) Profile {
	profile, _ := ctx.Value(currentUserKey{}).(Profile)
	return profile
}
