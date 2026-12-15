package kubernetes

import (
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	authv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	auditv1 "k8s.io/apiserver/pkg/apis/audit/v1"
	"sigs.k8s.io/randfill"

	"cargowatch/internal/event/audit"
	"cargowatch/internal/testpayload"
)

func TestReadWebhookNormalizesOnlyAuditMetadata(t *testing.T) {
	filler := randfill.NewWithSeed(1)
	at := time.Date(2026, 11, 21, 15, 1, 0, 123456000, time.UTC)
	response, err := json.Marshal(map[string]string{"data": "discard-me"})
	if err != nil {
		t.Fatal(err)
	}
	received := testpayload.NewAuditEvent(filler, "a", at, at)
	received.Stage = auditv1.StageRequestReceived
	completed := testpayload.NewAuditEvent(filler, "a", at, at.Add(530_865*time.Microsecond))
	completed.Level = auditv1.LevelMetadata
	completed.User.Username = "alice"
	completed.User.Extra = map[string]authv1.ExtraValue{"sensitive": {"discard-me"}}
	completed.ImpersonatedUser = &authv1.UserInfo{Username: "bob"}
	completed.SourceIPs = []string{"192.0.2.7"}
	completed.UserAgent = "kubectl/v1.35.0"
	completed.ObjectRef = &auditv1.ObjectReference{Resource: "secrets", Namespace: "demo", Name: "example"}
	completed.ResponseStatus = &metav1.Status{Code: http.StatusForbidden, Reason: metav1.StatusReasonForbidden, Message: "discard-me"}
	completed.Annotations = map[string]string{
		authorizationDecisionAnnotation: string(audit.AuthorizationForbid),
		authorizationReasonAnnotation:   "RBAC denied access",
		"example.test/extra":            "discard-me",
	}
	completed.RequestURI = "/api/v1?token=discard-me"
	completed.ResponseObject = &runtime.Unknown{Raw: response}
	input := testpayload.Audit(t, received, completed)

	records, err := (Reader{}).Read(strings.NewReader(input))
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 1 {
		t.Fatalf("got %d records, want one completed request", len(records))
	}

	record := records[0]
	if record.AuditID != "a" || record.Actor.Username != "alice" ||
		record.Impersonated == nil || record.Impersonated.Username != "bob" ||
		record.Target == nil || record.Target.Resource != "secrets" || record.Verb != "get" ||
		len(record.SourceIPs) != 1 || record.SourceIPs[0] != "192.0.2.7" ||
		record.ClientHint != "kubectl" || record.StatusCode != http.StatusForbidden || record.Outcome != audit.OutcomeForbidden ||
		record.Level != auditv1.LevelMetadata || record.StatusReason != metav1.StatusReasonForbidden ||
		record.AuthorizationDecision != audit.AuthorizationForbid || record.AuthorizationReason != "RBAC denied access" {
		t.Errorf("unexpected audit record: %+v", record)
	}

	data, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), "discard-me") {
		t.Fatal("output retained data outside the metadata allowlist")
	}
}

func TestReadWebhookRejectsMixedEventTypes(t *testing.T) {
	filler := randfill.NewWithSeed(1)
	at := time.Date(2026, 11, 21, 15, 1, 0, 0, time.UTC)
	event := testpayload.NewAuditEvent(filler, "a", at, at)
	event.APIVersion = "v1"
	event.Kind = "Pod"
	input := testpayload.Audit(t, event)
	if records, err := (Reader{}).Read(strings.NewReader(input)); err == nil || records != nil {
		t.Fatalf("expected the entire invalid batch to be rejected, got %v, %v", records, err)
	}
}

func TestReadWebhookRejectsInvalidStageOrMetadata(t *testing.T) {
	filler := randfill.NewWithSeed(1)
	at := time.Date(2026, 11, 21, 15, 1, 0, 123456000, time.UTC)
	invalidStage := testpayload.NewAuditEvent(filler, "a", at, at)
	invalidStage.Stage = "Unknown"
	missingTimestamps := testpayload.NewAuditEvent(filler, "missing-timestamps", time.Time{}, time.Time{})

	for _, event := range []auditv1.Event{invalidStage, missingTimestamps} {
		input := testpayload.Audit(t, event)
		if records, err := (Reader{}).Read(strings.NewReader(input)); err == nil || records != nil {
			t.Fatalf("expected invalid event to be rejected, got %v, %v", records, err)
		}
	}
}

func TestReadWebhookCapturesExecCommandOnlyWhenEnabled(t *testing.T) {
	filler := randfill.NewWithSeed(1)
	at := time.Date(2026, 12, 3, 15, 1, 0, 123456000, time.UTC)
	event := testpayload.NewAuditEvent(filler, "exec", at, at.Add(2*time.Second))
	event.Verb = "create"
	event.RequestURI = "/api/v1/namespaces/demo/pods/app/exec?container=worker&command=%2Fbin%2Fecho&command=&command=two+words&stdout=true&stdin=false&tty"
	event.ObjectRef = &auditv1.ObjectReference{
		Resource:    "pods",
		Subresource: "exec",
		Name:        "app",
		Namespace:   "demo",
		UID:         "pod-uid",
	}
	event.ResponseStatus = &metav1.Status{Code: http.StatusSwitchingProtocols}
	input := testpayload.Audit(t, event)

	events, err := (Reader{}).Read(strings.NewReader(input))
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 || events[0].ExecContainer != "worker" || events[0].Target == nil || events[0].Target.UID != "pod-uid" {
		t.Fatalf("unexpected audit events: %+v", events)
	}

	data, err := json.Marshal(events)
	if err != nil {
		t.Fatal(err)
	}
	options := events[0].ExecOptions
	if options == nil || options.Stdout == nil || !*options.Stdout || options.Stdin == nil || *options.Stdin ||
		options.TTY == nil || !*options.TTY || options.Stderr != nil || strings.Contains(string(data), "command") {
		t.Fatal("unexpected default exec metadata")
	}

	events, err = (Reader{CaptureExecCommand: true}).Read(strings.NewReader(input))
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 || events[0].ExecOptions == nil ||
		!slices.Equal(events[0].ExecOptions.Command, []string{"/bin/echo", "", "two words"}) {
		t.Fatal("expected command arguments in request order")
	}
}
