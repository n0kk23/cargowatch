package kubernetes

import (
	"net/http"
	"net/url"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	auditv1 "k8s.io/apiserver/pkg/apis/audit/v1"

	"cargowatch/internal/event/audit"
)

const (
	authorizationDecisionAnnotation = "authorization.k8s.io/decision"
	authorizationReasonAnnotation   = "authorization.k8s.io/reason"
)

func accessEvent(source auditv1.Event, captureExecCommand bool) audit.Event {
	var impersonated *audit.Identity
	if user := source.ImpersonatedUser; user != nil {
		impersonated = &audit.Identity{Username: user.Username, UID: user.UID, Groups: user.Groups}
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
	var statusReason metav1.StatusReason
	if source.ResponseStatus != nil {
		code = int(source.ResponseStatus.Code)
		statusReason = source.ResponseStatus.Reason
	}
	container, options := execRequest(target, source.RequestURI, captureExecCommand)

	return audit.Event{
		AuditID:               string(source.AuditID),
		Stage:                 source.Stage,
		Level:                 source.Level,
		RequestedAt:           source.RequestReceivedTimestamp.Time,
		ObservedAt:            source.StageTimestamp.Time,
		Actor:                 audit.Identity{Username: source.User.Username, UID: source.User.UID, Groups: source.User.Groups},
		Impersonated:          impersonated,
		SourceIPs:             source.SourceIPs,
		UserAgent:             source.UserAgent,
		ClientHint:            clientHint(source.UserAgent),
		Verb:                  source.Verb,
		Target:                target,
		ExecContainer:         container,
		ExecOptions:           options,
		RBACBinding:           rbacBinding(source, code),
		StatusCode:            code,
		StatusReason:          statusReason,
		Outcome:               outcome(source.Stage, code),
		AuthorizationDecision: audit.AuthorizationDecision(source.Annotations[authorizationDecisionAnnotation]),
		AuthorizationReason:   source.Annotations[authorizationReasonAnnotation],
	}
}

func execRequest(target *audit.Resource, requestURI string, captureCommand bool) (string, *audit.ExecOptions) {
	if target == nil || target.Group != "" || target.Resource != "pods" || target.Subresource != "exec" {
		return "", nil
	}

	uri, err := url.ParseRequestURI(requestURI)
	if err != nil {
		return "", nil
	}
	query, err := url.ParseQuery(uri.RawQuery)
	if err != nil {
		return "", nil
	}

	var container string
	if values := query["container"]; len(values) == 1 && len(validation.IsDNS1123Label(values[0])) == 0 {
		container = values[0]
	}
	options := audit.ExecOptions{
		Stdin:  execFlag(query["stdin"]),
		Stdout: execFlag(query["stdout"]),
		Stderr: execFlag(query["stderr"]),
		TTY:    execFlag(query["tty"]),
	}
	// Keep argv in request order, including empty arguments. The URI may carry secrets.
	if captureCommand {
		options.Command = query["command"]
	}
	if len(options.Command) == 0 && options.Stdin == nil && options.Stdout == nil && options.Stderr == nil && options.TTY == nil {
		return container, nil
	}
	return container, &options
}

func execFlag(values []string) *bool {
	if len(values) == 0 {
		return nil
	}
	var value *bool
	if err := runtime.Convert_Slice_string_To_Pointer_bool(&values, &value, nil); err != nil {
		return nil
	}
	return value
}

func clientHint(userAgent string) string {
	agent := strings.ToLower(userAgent)
	switch {
	case strings.HasPrefix(agent, "kubectl/"):
		return "kubectl"
	case strings.HasPrefix(agent, "kubernetes-dashboard/"):
		return "dashboard"
	case userAgent == "":
		return "unknown"
	default:
		return userAgent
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
