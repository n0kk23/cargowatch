package kubernetes

import (
	"encoding/json"
	"net/http"
	"net/url"

	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	auditv1 "k8s.io/apiserver/pkg/apis/audit/v1"

	"cargowatch/internal/event/audit"
)

func rbacBinding(source auditv1.Event, statusCode int) *audit.RBACBinding {
	ref := source.ObjectRef
	if source.Stage != auditv1.StageResponseComplete || statusCode < http.StatusOK ||
		statusCode >= http.StatusMultipleChoices || source.ResponseObject == nil ||
		ref == nil || ref.APIGroup != rbacv1.GroupName || ref.Subresource != "" {
		return nil
	}
	switch source.Verb {
	case "create", "update", "patch":
	default:
		return nil
	}

	var kind string
	switch ref.Resource {
	case "rolebindings":
		kind = "RoleBinding"
	case "clusterrolebindings":
		kind = "ClusterRoleBinding"
	default:
		return nil
	}

	uri, err := url.ParseRequestURI(source.RequestURI)
	if err != nil {
		return nil
	}
	query, err := url.ParseQuery(uri.RawQuery)
	if err != nil || query.Has("dryRun") {
		return nil
	}

	// The response describes the resulting binding even when the request was a
	// patch. Keep only the role and subjects from the response.
	var body struct {
		metav1.TypeMeta
		audit.RBACBinding
	}
	if err := json.Unmarshal(source.ResponseObject.Raw, &body); err != nil ||
		body.GroupVersionKind() != rbacv1.SchemeGroupVersion.WithKind(kind) ||
		body.RoleRef.APIGroup != rbacv1.GroupName || len(body.Subjects) == 0 {
		return nil
	}

	return &body.RBACBinding
}
