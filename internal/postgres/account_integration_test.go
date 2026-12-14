//go:build integration

package postgres_test

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
	"uuid"

	"cargowatch/internal/account"
	accounthandler "cargowatch/internal/account/handler"
	accountservice "cargowatch/internal/account/service"
	"cargowatch/internal/httpapi"
	"cargowatch/internal/postgres"
	"cargowatch/internal/secret"
)

func checkAccounts(t *testing.T, ctx context.Context, db *sql.DB, firstCluster, secondCluster uuid.UUID) {
	t.Helper()

	store := postgres.NewAccountStore(db, "", "")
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
	if err != nil || !current.Can(account.ReadEvents, account.Scope{ClusterID: firstCluster}) || current.Can(account.UpdateClusters, account.Scope{ClusterID: firstCluster}) ||
		!current.Can(account.ReadEvents, account.Scope{ClusterID: secondCluster}) || !current.Can(account.UpdateClusters, account.Scope{ClusterID: secondCluster}) || current.Can(account.ManageAccess, account.Scope{}) {
		t.Fatalf("unexpected cluster grants for active session: %+v, err=%v", current.Grants, err)
	}
	previous, err := service.Profile(ctx, firstToken)
	if err != nil || len(previous.Grants) != 0 {
		t.Fatalf("session without the group received grants: %+v, err=%v", previous.Grants, err)
	}
	anotherIssuer := identity
	anotherIssuer.Issuer = "https://keycloak.example/realms/another"
	otherToken, distinctProfile := signIn(anotherIssuer)
	if distinctProfile.ID == secondProfile.ID || len(distinctProfile.Grants) != 0 {
		t.Fatalf("identity or grants crossed issuer boundary: %+v", distinctProfile)
	}

	admin := account.RoleBinding{Group: group, Grant: account.Grant{Role: account.InstallationAdmin}}
	if err := store.GrantRole(ctx, identity.Issuer, admin); err != nil {
		t.Fatal(err)
	}
	current, err = service.Profile(ctx, secondToken)
	if err != nil || !current.Can(account.ManageAccess, account.Scope{}) {
		t.Fatalf("installation grant was not applied: %+v, err=%v", current.Grants, err)
	}
	for _, binding := range []account.RoleBinding{admin, reader} {
		if err := store.RevokeRole(ctx, identity.Issuer, binding); err != nil {
			t.Fatal(err)
		}
	}
	current, err = service.Profile(ctx, secondToken)
	if err != nil || current.Can(account.ManageAccess, account.Scope{}) || current.Can(account.ReadEvents, account.Scope{ClusterID: firstCluster}) || !current.Can(account.UpdateClusters, account.Scope{ClusterID: secondCluster}) {
		t.Fatalf("revocation did not take effect for active session: %+v, err=%v", current.Grants, err)
	}
	envStore := postgres.NewAccountStore(db, identity.Issuer, group)
	envService := accountservice.New(envStore)
	current, err = envService.Profile(ctx, secondToken)
	if err != nil || !current.Can(account.ManageAccess, account.Scope{}) {
		t.Fatalf("configured group did not grant admin: %+v, err=%v", current.Grants, err)
	}
	previous, err = envService.Profile(ctx, firstToken)
	if err != nil || previous.Can(account.ManageAccess, account.Scope{}) {
		t.Fatalf("session without the configured group received admin: %+v, err=%v", previous.Grants, err)
	}
	if _, err := envService.Profile(ctx, otherToken); !errors.Is(err, account.ErrSessionNotFound) {
		t.Fatalf("session from a different issuer returned %v", err)
	}
	checkRESTAdministration(t, ctx, db, envService, envStore, identity.Issuer, firstToken, secondToken, firstCluster, secondCluster)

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
	if err != nil || len(current.Grants) != 3 || current.Can(account.ReadEvents, account.Scope{ClusterID: firstCluster}) ||
		!current.Can(account.ReadEvents, account.Scope{ClusterID: firstCluster, Namespace: namespace}) || !current.Can(account.ReadEvents, account.Scope{ClusterID: firstCluster, Namespace: anotherReader.Namespace}) {
		t.Fatalf("namespace grants for active session: %+v, err=%v", current.Grants, err)
	}
	if err := store.RevokeRole(ctx, identity.Issuer, scopedReader); err != nil {
		t.Fatal(err)
	}
	current, err = service.Profile(ctx, secondToken)
	if err != nil || current.Can(account.ReadEvents, account.Scope{ClusterID: firstCluster, Namespace: namespace}) || !current.Can(account.ReadEvents, account.Scope{ClusterID: firstCluster, Namespace: anotherReader.Namespace}) {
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

func checkRESTAdministration(t *testing.T, ctx context.Context, db *sql.DB, sessions *accountservice.Service, store *postgres.AccountStore, issuer string, readerToken, adminToken secret.Secret, firstCluster, secondCluster uuid.UUID) {
	t.Helper()

	const timeout = 5 * time.Second // time budget for each registry request
	router := httpapi.New(httpapi.Config{
		Accounts:             accounthandler.New(nil, sessions, false),
		RoleBindings:         accountservice.NewRoleBindings(store, issuer, timeout),
		RolePermissions:      accountservice.NewRolePermissions(store, timeout),
		AgentRegistrar:       postgres.NewAgentStore(db),
		AgentRegistryTimeout: timeout,
	})
	request := func(method, route, body string, token secret.Secret, status int) {
		t.Helper()
		req := httptest.NewRequestWithContext(ctx, method, route, strings.NewReader(body))
		req.AddCookie(&http.Cookie{Name: "cargowatch_session", Value: token.Reveal()})
		response := httptest.NewRecorder()
		router.ServeHTTP(response, req)
		if response.Code != status {
			t.Fatalf("%s %s: status = %d, want %d, body = %s", method, route, response.Code, status, response.Body)
		}
	}
	const rolesPath = "/v1/role-bindings"
	const group = "/Applications/Pay"
	const namespace = "payments"
	body := `{"group":"` + group + `","role":"reader","clusterId":"` + firstCluster.String() + `","namespace":"` + namespace + `"}`
	request(http.MethodGet, rolesPath, "", readerToken, http.StatusForbidden)
	request(http.MethodPost, rolesPath, body, readerToken, http.StatusForbidden)
	request(http.MethodPost, rolesPath, body, adminToken, http.StatusNoContent)

	viewerToken, err := sessions.SignIn(ctx, account.Identity{Issuer: issuer, Subject: "rest-viewer", Groups: []string{group}})
	if err != nil {
		t.Fatal(err)
	}
	viewer, err := sessions.Profile(ctx, viewerToken)
	if err != nil || !viewer.Can(account.ReadEvents, account.Scope{ClusterID: firstCluster, Namespace: namespace}) || viewer.Can(account.ReadEvents, account.Scope{ClusterID: firstCluster}) {
		t.Fatalf("REST grant not applied: %+v, err=%v", viewer.Grants, err)
	}
	const policiesPath = "/v1/roles"
	const readerPolicyPath = policiesPath + "/reader/permissions"
	const adminPolicyPath = policiesPath + "/admin/permissions"
	const addAlertPermission = `{"permissions":["events.read","clusters.read","alerts.updateStatus"]}`
	const revokeAlertPermission = `{"permissions":["events.read","clusters.read"]}`
	request(http.MethodGet, policiesPath, "", viewerToken, http.StatusForbidden)
	request(http.MethodGet, policiesPath, "", adminToken, http.StatusOK)
	request(http.MethodPut, readerPolicyPath, addAlertPermission, viewerToken, http.StatusForbidden)
	request(http.MethodPut, adminPolicyPath, `{"permissions":[]}`, adminToken, http.StatusBadRequest)
	request(http.MethodPut, readerPolicyPath, `{"permissions":["access.manage"]}`, adminToken, http.StatusBadRequest)
	request(http.MethodPut, readerPolicyPath, addAlertPermission, adminToken, http.StatusNoContent)

	viewer, err = sessions.Profile(ctx, viewerToken)
	if err != nil || !viewer.Can(account.UpdateAlerts, account.Scope{ClusterID: firstCluster, Namespace: namespace}) ||
		viewer.Can(account.UpdateAlerts, account.Scope{ClusterID: firstCluster}) ||
		viewer.Can(account.UpdateAlerts, account.Scope{ClusterID: secondCluster, Namespace: namespace}) {
		t.Fatalf("role permission escaped its assigned scope or was missing: %+v, err=%v", viewer, err)
	}

	request(http.MethodPut, readerPolicyPath, revokeAlertPermission, adminToken, http.StatusNoContent)
	viewer, err = sessions.Profile(ctx, viewerToken)
	if err != nil || viewer.Can(account.UpdateAlerts, account.Scope{ClusterID: firstCluster, Namespace: namespace}) {
		t.Fatalf("role permission was not revoked in the active session: %+v, err=%v", viewer, err)
	}

	params := url.Values{"group": {group}, "role": {"reader"}, "cluster_id": {firstCluster.String()}, "namespace": {namespace}}
	request(http.MethodDelete, rolesPath+"?"+params.Encode(), "", adminToken, http.StatusNoContent)
	viewer, err = sessions.Profile(ctx, viewerToken)
	if err != nil || viewer.Can(account.ReadEvents, account.Scope{ClusterID: firstCluster, Namespace: namespace}) {
		t.Fatalf("REST revocation not applied: %+v, err=%v", viewer.Grants, err)
	}

	const agentID = "7aac1544-cc40-4293-a52a-7b958d5a78ab"
	firstRegistration := "/v1/clusters/" + firstCluster.String() + "/agents/" + agentID
	secondRegistration := "/v1/clusters/" + secondCluster.String() + "/agents/" + agentID
	request(http.MethodPut, firstRegistration, "", readerToken, http.StatusForbidden)
	request(http.MethodPut, firstRegistration, "", adminToken, http.StatusNoContent)
	request(http.MethodPut, firstRegistration, "", adminToken, http.StatusNoContent)
	request(http.MethodPut, secondRegistration, "", adminToken, http.StatusConflict)
}
