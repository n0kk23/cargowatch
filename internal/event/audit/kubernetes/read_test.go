package kubernetes

import (
	"encoding/json"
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
	completed.User.Username = "alice"
	completed.User.Extra = map[string]authv1.ExtraValue{"sensitive": {"discard-me"}}
	completed.ImpersonatedUser = &authv1.UserInfo{Username: "bob"}
	completed.SourceIPs = []string{"192.0.2.7"}
	completed.UserAgent = "kubectl/v1.35.0"
	completed.ObjectRef = &auditv1.ObjectReference{Resource: "secrets", Namespace: "demo", Name: "example"}
	completed.ResponseStatus = &metav1.Status{Code: 403, Message: "discard-me"}
	completed.RequestURI = "/api/v1?token=discard-me"
	completed.ResponseObject = &runtime.Unknown{Raw: response}
	input := testpayload.Audit(t, received, completed)

	records, err := Read(strings.NewReader(input), "demo")
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 1 {
		t.Fatalf("got %d records, want one completed request", len(records))
	}

	record := records[0]
	if record.ClusterID != "demo" || record.AuditID != "a" || record.Actor.Username != "alice" ||
		record.Impersonated == nil || record.Impersonated.Username != "bob" ||
		record.Target == nil || record.Target.Resource != "secrets" || record.Verb != "get" ||
		len(record.SourceIPs) != 1 || record.SourceIPs[0] != "192.0.2.7" ||
		record.ClientHint != audit.ClientHintKubectl || record.StatusCode != 403 || record.Outcome != audit.OutcomeForbidden {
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
	if records, err := Read(strings.NewReader(input), "demo"); err == nil || records != nil {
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
		if records, err := Read(strings.NewReader(input), "demo"); err == nil || records != nil {
			t.Fatalf("expected invalid event to be rejected, got %v, %v", records, err)
		}
	}
}

func TestReadWebhookKeepsOnlyContainerFromExecQuery(t *testing.T) {
	filler := randfill.NewWithSeed(1)
	at := time.Date(2026, 12, 3, 15, 1, 0, 123456000, time.UTC)
	event := testpayload.NewAuditEvent(filler, "exec", at, at.Add(2*time.Second))
	event.Verb = "create"
	event.RequestURI = "/api/v1/namespaces/demo/pods/app/exec?container=worker&command=discard-me&stdout=true"
	event.ObjectRef = &auditv1.ObjectReference{
		Resource:    "pods",
		Subresource: "exec",
		Name:        "app",
		Namespace:   "demo",
		UID:         "pod-uid",
	}
	event.ResponseStatus = &metav1.Status{Code: 101}
	input := testpayload.Audit(t, event)

	events, err := Read(strings.NewReader(input), "demo")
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
	if strings.Contains(string(data), "discard-me") {
		t.Fatal("exec command leaked into stored metadata")
	}
}
