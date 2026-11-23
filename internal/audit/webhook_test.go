package audit

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	authv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	auditv1 "k8s.io/apiserver/pkg/apis/audit/v1"

	"cargowatch/internal/testpayload"
)

func TestReadWebhookNormalizesOnlyAuditMetadata(t *testing.T) {
	at := metav1.NewMicroTime(time.Date(2026, 11, 21, 15, 1, 0, 123456000, time.UTC))
	response, err := json.Marshal(map[string]string{"data": "discard-me"})
	if err != nil {
		t.Fatal(err)
	}
	input := testpayload.Audit(t,
		auditv1.Event{AuditID: "a", Stage: auditv1.StageRequestReceived, RequestReceivedTimestamp: at, StageTimestamp: at},
		auditv1.Event{
			AuditID: "a", Stage: auditv1.StageResponseComplete, RequestReceivedTimestamp: at,
			StageTimestamp:   metav1.NewMicroTime(time.Date(2026, 11, 21, 15, 1, 1, 654321000, time.UTC)),
			User:             authv1.UserInfo{Username: "alice", Extra: map[string]authv1.ExtraValue{"sensitive": {"discard-me"}}},
			ImpersonatedUser: &authv1.UserInfo{Username: "bob"},
			SourceIPs:        []string{"192.0.2.7"}, UserAgent: "kubectl/v1.35.0", Verb: "get",
			ObjectRef:      &auditv1.ObjectReference{Resource: "secrets", Namespace: "demo", Name: "example"},
			ResponseStatus: &metav1.Status{Code: 403, Message: "discard-me"},
			RequestURI:     "/api/v1?token=discard-me", ResponseObject: &runtime.Unknown{Raw: response},
		},
	)

	records, err := ReadWebhook(strings.NewReader(input), "demo")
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
		record.ClientHint != "kubectl" || record.StatusCode != 403 || record.Outcome != "forbidden" {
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
	input := testpayload.Audit(t, auditv1.Event{
		APIVersion: "v1",
		Kind:       "Pod",
	})
	if records, err := ReadWebhook(strings.NewReader(input), "demo"); err == nil || records != nil {
		t.Fatalf("expected the entire invalid batch to be rejected, got %v, %v", records, err)
	}
}

func TestReadWebhookRejectsInvalidStageOrMetadata(t *testing.T) {
	at := metav1.NewMicroTime(time.Date(2026, 11, 21, 15, 1, 0, 123456000, time.UTC))
	for _, event := range []auditv1.Event{
		{AuditID: "a", Stage: "Unknown", RequestReceivedTimestamp: at, StageTimestamp: at},
		{AuditID: "missing-timestamps", Stage: auditv1.StageResponseComplete},
	} {
		input := testpayload.Audit(t, event)
		if records, err := ReadWebhook(strings.NewReader(input), "demo"); err == nil || records != nil {
			t.Fatalf("expected invalid event to be rejected, got %v, %v", records, err)
		}
	}
}

func TestReadWebhookKeepsOnlyContainerFromExecQuery(t *testing.T) {
	at := time.Date(2026, 12, 3, 15, 1, 0, 123456000, time.UTC)
	input := testpayload.Audit(t, auditv1.Event{
		AuditID: "exec", Stage: auditv1.StageResponseComplete, Verb: "create",
		RequestReceivedTimestamp: metav1.NewMicroTime(at),
		StageTimestamp:           metav1.NewMicroTime(at.Add(2 * time.Second)),
		RequestURI:               "/api/v1/namespaces/demo/pods/app/exec?container=worker&command=discard-me&stdout=true",
		ObjectRef:                &auditv1.ObjectReference{Resource: "pods", Subresource: "exec", Name: "app", Namespace: "demo", UID: "pod-uid"},
		ResponseStatus:           &metav1.Status{Code: 101},
	})

	events, err := ReadWebhook(strings.NewReader(input), "demo")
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
