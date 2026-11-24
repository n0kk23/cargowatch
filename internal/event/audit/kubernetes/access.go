package kubernetes

import (
	"net/http"
	"net/url"
	"strings"

	authenticationv1 "k8s.io/api/authentication/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	auditv1 "k8s.io/apiserver/pkg/apis/audit/v1"

	"cargowatch/internal/event/audit"
)

func accessEvent(source auditv1.Event, clusterID string) audit.Event {
	var impersonated *audit.Identity
	if source.ImpersonatedUser != nil {
		identity := identityFromUser(*source.ImpersonatedUser)
		impersonated = &identity
	}
	var target *audit.Resource
	if ref := source.ObjectRef; ref != nil {
		target = &audit.Resource{
			Group:       ref.APIGroup,
			Resource:    ref.Resource,
			Subresource: ref.Subresource,
			Namespace:   ref.Namespace,
			Name:        ref.Name,
			UID:         string(ref.UID),
		}
	}
	var code int
	if source.ResponseStatus != nil {
		code = int(source.ResponseStatus.Code)
	}

	return audit.Event{
		ClusterID:     clusterID,
		AuditID:       string(source.AuditID),
		Stage:         source.Stage,
		RequestedAt:   source.RequestReceivedTimestamp.Time,
		ObservedAt:    source.StageTimestamp.Time,
		Actor:         identityFromUser(source.User),
		Impersonated:  impersonated,
		SourceIPs:     source.SourceIPs,
		UserAgent:     source.UserAgent,
		ClientHint:    clientHint(source.UserAgent),
		Verb:          source.Verb,
		Target:        target,
		ExecContainer: execContainer(target, source.RequestURI),
		StatusCode:    code,
		Outcome:       outcome(source.Stage, code),
	}
}

func execContainer(target *audit.Resource, requestURI string) string {
	if target == nil || target.Group != "" || target.Resource != "pods" || target.Subresource != "exec" {
		return ""
	}

	uri, err := url.ParseRequestURI(requestURI)
	if err != nil {
		return ""
	}
	query, err := url.ParseQuery(uri.RawQuery)
	if err != nil {
		return ""
	}
	values := query["container"]
	if len(values) != 1 || len(validation.IsDNS1123Label(values[0])) != 0 {
		return ""
	}
	return values[0]
}

func identityFromUser(source authenticationv1.UserInfo) audit.Identity {
	return audit.Identity{Username: source.Username, UID: source.UID, Groups: source.Groups}
}

func clientHint(userAgent string) audit.ClientHint {
	agent := strings.ToLower(userAgent)
	switch {
	case strings.HasPrefix(agent, "kubectl/"):
		return audit.ClientHintKubectl
	case strings.HasPrefix(agent, "kubernetes-dashboard/"):
		return audit.ClientHintDashboard
	default:
		return audit.ClientHintUnknown
	}
}

func outcome(stage auditv1.Stage, code int) audit.Outcome {
	switch {
	case stage == auditv1.StagePanic || code >= http.StatusInternalServerError:
		return audit.OutcomeServerError
	case code == http.StatusUnauthorized:
		return audit.OutcomeUnauthenticated
	case code == http.StatusForbidden:
		return audit.OutcomeForbidden
	case code >= http.StatusBadRequest:
		return audit.OutcomeRequestError
	case code == http.StatusSwitchingProtocols || code >= http.StatusOK && code < http.StatusMultipleChoices:
		return audit.OutcomeAccepted
	case code >= http.StatusMultipleChoices:
		return audit.OutcomeRedirected
	default:
		return audit.OutcomeUnknown
	}
}
