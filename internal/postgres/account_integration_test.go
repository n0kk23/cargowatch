//go:build integration

package postgres_test

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"testing"
	"uuid"

	"cargowatch/internal/account"
	accountservice "cargowatch/internal/account/service"
	"cargowatch/internal/postgres"
	"cargowatch/internal/secret"
)

func checkAccounts(t *testing.T, ctx context.Context, db *sql.DB, firstCluster, secondCluster uuid.UUID) {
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

	const group = "/Security/SOC"
	identity := account.Identity{Issuer: "https://keycloak.example/realms/cargowatch", Subject: "subject", Email: "first@example.test"}
	firstToken, firstProfile := signIn(identity)
	identity.Email = "updated@example.test"
	identity.EmailVerified = true
	identity.Groups = []string{group}
	secondToken, secondProfile := signIn(identity)
	if firstToken.Reveal() == secondToken.Reveal() || firstProfile.ID != secondProfile.ID || secondProfile.Email != identity.Email || !secondProfile.EmailVerified {
		t.Fatalf("identity or email was not carried over correctly: %v %v", firstProfile, secondProfile)
	}
	if len(secondProfile.Grants) != 0 {
		t.Fatalf("an unbound group received grants: %+v", secondProfile.Grants)
	}
	reader := account.RoleBinding{Group: group, Grant: account.Grant{Role: account.ClusterReader, ClusterID: &firstCluster}}
	operator := account.RoleBinding{Group: group, Grant: account.Grant{Role: account.ClusterOperator, ClusterID: &secondCluster}}
	for _, binding := range []account.RoleBinding{reader, operator, reader} {
		if err := store.GrantRole(ctx, identity.Issuer, binding); err != nil {
			t.Fatal(err)
		}
	}
	bindings, err := store.ListRoleBindings(ctx, identity.Issuer)
	if err != nil || len(bindings) != 2 {
		t.Fatalf("duplicate grant changed the bindings: %+v, err=%v", bindings, err)
	}

	current, err := service.Profile(ctx, secondToken)
	if err != nil || !current.CanReadCluster(firstCluster) || current.CanManageCluster(firstCluster) ||
		!current.CanReadCluster(secondCluster) || !current.CanManageCluster(secondCluster) || current.IsInstallationAdmin() {
		t.Fatalf("unexpected cluster grants for active session: %+v, err=%v", current.Grants, err)
	}
	previous, err := service.Profile(ctx, firstToken)
	if err != nil || len(previous.Grants) != 0 {
		t.Fatalf("session without the group received grants: %+v, err=%v", previous.Grants, err)
	}
	anotherIssuer := identity
	anotherIssuer.Issuer = "https://keycloak.example/realms/another"
	_, distinctProfile := signIn(anotherIssuer)
	if distinctProfile.ID == secondProfile.ID || len(distinctProfile.Grants) != 0 {
		t.Fatalf("identity or grants crossed issuer boundary: %+v", distinctProfile)
	}

	admin := account.RoleBinding{Group: group, Grant: account.Grant{Role: account.InstallationAdmin}}
	if err := store.GrantRole(ctx, identity.Issuer, admin); err != nil {
		t.Fatal(err)
	}
	current, err = service.Profile(ctx, secondToken)
	if err != nil || !current.IsInstallationAdmin() {
		t.Fatalf("installation grant was not applied: %+v, err=%v", current.Grants, err)
	}
	for _, binding := range []account.RoleBinding{admin, reader} {
		if err := store.RevokeRole(ctx, identity.Issuer, binding); err != nil {
			t.Fatal(err)
		}
	}
	current, err = service.Profile(ctx, secondToken)
	if err != nil || current.IsInstallationAdmin() || current.CanReadCluster(firstCluster) || !current.CanManageCluster(secondCluster) {
		t.Fatalf("revocation did not take effect for active session: %+v, err=%v", current.Grants, err)
	}

	const namespace = "payments"
	scopedReader := reader
	scopedReader.Namespace = namespace
	anotherReader := scopedReader
	anotherReader.Namespace = "finance"
	for _, binding := range []account.RoleBinding{scopedReader, anotherReader, scopedReader} {
		if err := store.GrantRole(ctx, identity.Issuer, binding); err != nil {
			t.Fatal(err)
		}
	}
	current, err = service.Profile(ctx, secondToken)
	if err != nil || len(current.Grants) != 3 || current.CanReadCluster(firstCluster) ||
		!current.CanReadNamespace(firstCluster, namespace) || !current.CanReadNamespace(firstCluster, anotherReader.Namespace) {
		t.Fatalf("namespace grants for active session: %+v, err=%v", current.Grants, err)
	}
	if err := store.RevokeRole(ctx, identity.Issuer, scopedReader); err != nil {
		t.Fatal(err)
	}
	current, err = service.Profile(ctx, secondToken)
	if err != nil || current.CanReadNamespace(firstCluster, namespace) || !current.CanReadNamespace(firstCluster, anotherReader.Namespace) {
		t.Fatalf("revoking one namespace changed another grant: %+v, err=%v", current.Grants, err)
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
