//go:build integration

package postgres_test

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"testing"

	"cargowatch/internal/account"
	accountservice "cargowatch/internal/account/service"
	"cargowatch/internal/postgres"
	"cargowatch/internal/secret"
)

func checkAccounts(t *testing.T, ctx context.Context, db *sql.DB) {
	t.Helper()

	store := postgres.NewAccountStore(db)
	if err := store.Check(ctx); err != nil {
		t.Fatal(err)
	}
	service := accountservice.New(store)
	signIn := func(identity account.Identity) (secret.Secret, account.Profile) {
		t.Helper()
		token, err := service.SignIn(ctx, identity)
		if err != nil {
			t.Fatal(err)
		}
		profile, err := service.Profile(ctx, token)
		if err != nil {
			t.Fatal(err)
		}
		return token, profile
	}

	identity := account.Identity{Issuer: "https://keycloak.example/realms/cargowatch", Subject: "subject", Email: "first@example.test"}
	firstToken, firstProfile := signIn(identity)
	identity.Email = "updated@example.test"
	identity.EmailVerified = true
	secondToken, secondProfile := signIn(identity)
	if firstToken.Reveal() == secondToken.Reveal() || firstProfile.ID != secondProfile.ID || secondProfile.Email != identity.Email || !secondProfile.EmailVerified {
		t.Fatalf("identity or email was not carried over correctly: %v %v", firstProfile, secondProfile)
	}
	identity.Issuer = "https://keycloak.example/realms/another"
	_, distinctProfile := signIn(identity)
	if distinctProfile.ID == secondProfile.ID {
		t.Fatal("accounts from different issuers shared a user ID")
	}

	if err := service.SignOut(ctx, secondToken); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Profile(ctx, secondToken); !errors.Is(err, account.ErrSessionNotFound) {
		t.Fatalf("signed-out session returned %v", err)
	}
	hash := sha256.Sum256([]byte(firstToken.Reveal()))
	result, err := db.ExecContext(ctx, `UPDATE user_sessions SET expires_at = '2000-01-01T00:00:00Z' WHERE token_hash = $1`, hash[:])
	if err != nil {
		t.Fatal(err)
	}
	if count, err := result.RowsAffected(); err != nil || count != 1 {
		t.Fatalf("updated %d sessions by token hash: %v", count, err)
	}
	if _, err := service.Profile(ctx, firstToken); !errors.Is(err, account.ErrSessionNotFound) {
		t.Fatalf("expired session returned %v", err)
	}
}
