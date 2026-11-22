package audit

import (
	"net/http"
	"strings"

	authenticationv1 "k8s.io/api/authentication/v1"
	auditv1 "k8s.io/apiserver/pkg/apis/audit/v1"
)

func recordFromEvent(source auditv1.Event, clusterID string) AccessEvent {
	var impersonated *Identity
	if source.ImpersonatedUser != nil {
		identity := identityFromUser(*source.ImpersonatedUser)
		impersonated = &identity
	}
	var target *Resource
	if ref := source.ObjectRef; ref != nil {
		target = &Resource{
			Group:       ref.APIGroup,
			Resource:    ref.Resource,
			Subresource: ref.Subresource,
			Namespace:   ref.Namespace,
			Name:        ref.Name,
		}
	}
	var code int
	if source.ResponseStatus != nil {
		code = int(source.ResponseStatus.Code)
	}

	return AccessEvent{
		ClusterID:    clusterID,
		AuditID:      string(source.AuditID),
		Stage:        string(source.Stage),
		RequestedAt:  source.RequestReceivedTimestamp.Time,
		ObservedAt:   source.StageTimestamp.Time,
		Actor:        identityFromUser(source.User),
		Impersonated: impersonated,
		SourceIPs:    source.SourceIPs,
		UserAgent:    source.UserAgent,
		ClientHint:   clientHint(source.UserAgent),
		Verb:         source.Verb,
		Target:       target,
		StatusCode:   code,
		Outcome:      outcome(source.Stage, code),
	}
}

func identityFromUser(source authenticationv1.UserInfo) Identity {
	return Identity{Username: source.Username, UID: source.UID, Groups: source.Groups}
}

func clientHint(userAgent string) string {
	agent := strings.ToLower(userAgent)
	switch {
	case strings.HasPrefix(agent, "kubectl/"):
		return "kubectl"
	case strings.HasPrefix(agent, "kubernetes-dashboard/"):
		return "dashboard"
	default:
		return "unknown"
	}
}

func outcome(stage auditv1.Stage, code int) string {
	switch {
	case stage == auditv1.StagePanic || code >= http.StatusInternalServerError:
		return "server_error"
	case code == http.StatusUnauthorized:
		return "unauthenticated"
	case code == http.StatusForbidden:
		return "forbidden"
	case code >= http.StatusBadRequest:
		return "request_error"
	case code == http.StatusSwitchingProtocols || code >= http.StatusOK && code < http.StatusMultipleChoices:
		return "accepted"
	case code >= http.StatusMultipleChoices:
		return "redirected"
	default:
		return "unknown"
	}
}
