package httpapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"uuid"

	"cargowatch/internal/account"
	accounthandler "cargowatch/internal/account/handler"
	"cargowatch/internal/detection"
	"cargowatch/internal/secret"
)

func TestDetectionPreviewRequiresBothPermissions(t *testing.T) {
	clusterID := uuid.MustParse(testClusterID)
	sessions := &previewSessions{profile: account.Profile{
		RolePermissions: map[account.Role][]account.Permission{
			account.ClusterOperator: {account.ManageDetectionRules},
		},
	}}
	preview := &previewScopeFixture{}
	handler := New(Config{
		Accounts:                  accounthandler.New(nil, sessions, false),
		DetectionPreview:          preview,
		DetectionPreviewMaxWindow: time.Hour,
	})

	const namespace = "payments"
	namespaceRead := account.Grant{Role: account.ClusterReader, ClusterID: &clusterID, Namespace: namespace}
	clusterManage := account.Grant{Role: account.ClusterOperator, ClusterID: &clusterID}
	path := "/v1/custom-detection-rules/preview?cluster_id=" + clusterID.String()

	check := func(path string, want int) {
		t.Helper()
		body := `{"source":"hubble","condition":"verdict == 'DROPPED'","from":"2026-12-01T12:00:00Z","through":"2026-12-01T12:30:00Z"}`
		request := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		request.AddCookie(&http.Cookie{Name: "cargowatch_session", Value: "token"})
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code != want {
			t.Fatalf("status = %d, want %d: %s", response.Code, want, response.Body)
		}
	}

	sessions.profile.Grants = []account.Grant{namespaceRead}
	check(path+"&namespace="+namespace, http.StatusForbidden)
	sessions.profile.Grants = []account.Grant{clusterManage}
	check(path+"&namespace="+namespace, http.StatusForbidden)
	sessions.profile.Grants = []account.Grant{clusterManage, namespaceRead}
	check(path, http.StatusForbidden)
	check(path+"&namespace=other", http.StatusForbidden)
	if preview.query.ClusterID != uuid.Nil() {
		t.Fatal("an unauthorized request reached the preview service")
	}

	check(path+"&namespace="+namespace, http.StatusOK)
	if preview.query.ClusterID != clusterID || preview.query.Namespace != namespace || !preview.query.WithinNamespace {
		t.Fatalf("incorrect preview scope: %+v", preview.query)
	}
}

type previewSessions struct {
	testSessions
	profile account.Profile
}

func (s *previewSessions) Profile(context.Context, secret.Secret) (account.Profile, error) {
	return s.profile, nil
}

type previewScopeFixture struct {
	query detection.PreviewQuery
}

func (s *previewScopeFixture) Run(_ context.Context, query detection.PreviewQuery) (detection.PreviewResult, error) {
	s.query = query
	return detection.PreviewResult{ByNamespace: map[string]int{}, Examples: []detection.PreviewExample{}}, nil
}
