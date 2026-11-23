package audit

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestReadWebhookNormalizesOnlyAuditMetadata(t *testing.T) {
	const input = `{"apiVersion":"audit.k8s.io/v1","kind":"EventList","items":[
		{"auditID":"a","stage":"RequestReceived",
		"requestReceivedTimestamp":"2026-11-21T15:01:00.123456Z","stageTimestamp":"2026-11-21T15:01:00.123456Z"},
		{"auditID":"a","stage":"ResponseComplete",
		"requestReceivedTimestamp":"2026-11-21T15:01:00.123456Z","stageTimestamp":"2026-11-21T15:01:01.654321Z",
		"user":{"username":"alice","extra":{"sensitive":["discard-me"]}},
		"impersonatedUser":{"username":"bob"},"sourceIPs":["192.0.2.7"],"userAgent":"kubectl/v1.35.0",
		"verb":"get","objectRef":{"resource":"secrets","namespace":"demo","name":"example"},
		"responseStatus":{"code":403,"message":"discard-me"},
		"requestURI":"/api/v1?token=discard-me","responseObject":{"data":"discard-me"}}]}`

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
	const input = `{"apiVersion":"audit.k8s.io/v1","kind":"EventList","items":[{"apiVersion":"v1","kind":"Pod"}]}`
	if records, err := ReadWebhook(strings.NewReader(input), "demo"); err == nil || records != nil {
		t.Fatalf("expected the entire invalid batch to be rejected, got %v, %v", records, err)
	}
}

func TestReadWebhookRejectsInvalidStageOrMetadata(t *testing.T) {
	const metadata = `"auditID":"a","requestReceivedTimestamp":"2026-11-21T15:01:00.123456Z",
		"stageTimestamp":"2026-11-21T15:01:01.654321Z"`
	for _, item := range []string{
		`{"stage":"Unknown",` + metadata + `}`,
		`{"stage":"ResponseComplete","auditID":"missing-timestamps"}`,
	} {
		input := `{"apiVersion":"audit.k8s.io/v1","kind":"EventList","items":[` + item + `]}`
		if records, err := ReadWebhook(strings.NewReader(input), "demo"); err == nil || records != nil {
			t.Fatalf("expected invalid event to be rejected, got %v, %v", records, err)
		}
	}
}

func TestReadWebhookKeepsOnlyContainerFromExecQuery(t *testing.T) {
	const input = `{"apiVersion":"audit.k8s.io/v1","kind":"EventList","items":[{
		"auditID":"exec","stage":"ResponseComplete","verb":"create",
		"requestReceivedTimestamp":"2026-12-03T15:01:00.123456Z","stageTimestamp":"2026-12-03T15:01:02.123456Z",
		"requestURI":"/api/v1/namespaces/demo/pods/app/exec?container=worker&command=discard-me&stdout=true",
		"objectRef":{"resource":"pods","subresource":"exec","name":"app","namespace":"demo","uid":"pod-uid"},
		"responseStatus":{"code":101}}]}`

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
