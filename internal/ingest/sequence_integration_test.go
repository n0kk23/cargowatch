//go:build integration

package ingest

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"testing"
	"time"

	"github.com/cilium/tetragon/api/v1/tetragon"
	"github.com/nats-io/nats.go/jetstream"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/randfill"

	"cargowatch/internal/event/audit"
	"cargowatch/internal/event/exec"
	"cargowatch/internal/event/process"
	"cargowatch/internal/eventstore/queries"
	ingestv1 "cargowatch/internal/ingest/v1"
	"cargowatch/internal/testpayload"
)

func checkExecSequences(t *testing.T, ctx context.Context, stream jetstream.Stream, sender, other ingestv1.Ingest_StreamClient, db *queries.Queries, expectedCluster string) {
	t.Helper()

	const (
		namespace = "sequence"
		container = "app"
		podUID    = "sequence-pod-uid"
		node      = "worker-a"
	)
	at := time.Date(2026, time.December, 12, 10, 0, 0, 0, time.UTC)
	processAt := at.Add(time.Second)
	batchNumber := 100
	send := func(client ingestv1.Ingest_StreamClient, source ingestv1.Source, payload string) {
		t.Helper()
		batchNumber++
		batch := &ingestv1.Batch{
			Id:      fmt.Sprintf("00000000-0000-0000-0003-%012d", batchNumber),
			Source:  source,
			Payload: []byte(payload),
		}
		checkReceipt(t, client, batch, false)
		waitForStreamMessages(t, ctx, stream, 0)
	}
	sendAudit := func(client ingestv1.Ingest_StreamClient, id, pod string) {
		record := execAuditEvent(types.UID(id), at)
		record.ObjectRef.Name = pod
		record.ObjectRef.Namespace = namespace
		record.ObjectRef.UID = podUID
		record.RequestURI = "/api?container=" + container
		send(client, ingestv1.Source_SOURCE_KUBERNETES_AUDIT, testpayload.Audit(t, record))
	}
	sendProcess := func(id, pod, uid, containerName string, when time.Time) {
		metadata := &tetragon.Pod{
			Namespace: namespace,
			Name:      pod,
			Uid:       uid,
			Container: &tetragon.Container{Name: containerName},
		}
		record := testpayload.NewProcess(randfill.NewWithSeed(2), id, metadata)
		send(sender, ingestv1.Source_SOURCE_TETRAGON, testpayload.Tetragon(t, testpayload.ProcessExec(node, when, record)))
	}

	check := func(want map[string]exec.State, processIDs ...string) {
		t.Helper()
		alerts, err := db.ListDetectionAlerts(ctx, queries.ListDetectionAlertsParams{ArgRule: "pods-exec-process"})
		if err != nil {
			t.Fatal(err)
		}
		got := make(map[string]exec.State)
		for _, alert := range alerts {
			var key audit.Key
			if err := json.Unmarshal([]byte(alert.EventKey), &key); err != nil {
				t.Fatal(err)
			}
			var match exec.Sequence
			if err := json.Unmarshal([]byte(alert.Sequence), &match); err != nil {
				t.Fatal(err)
			}
			if alert.ClusterID != expectedCluster || key.ClusterID != alert.ClusterID || key.RequestedUS != at.UnixMicro() {
				t.Fatalf("unexpected audit reference for %s: %+v", alert.ClusterID, key)
			}
			if _, duplicate := got[key.AuditID]; duplicate {
				t.Fatalf("duplicate alert for %s", key.AuditID)
			}
			got[key.AuditID] = match.State
			if key.AuditID == "process-first" || key.AuditID == "competing-audit" || key.AuditID == "next-page" {
				if len(match.ProcessKeys) != len(processIDs) {
					t.Fatalf("got process keys %+v, want %v", match.ProcessKeys, processIDs)
				}
				for i, id := range processIDs {
					expected := process.Key{
						OccurredUS: processAt.UnixMicro(),
						ClusterID:  alert.ClusterID,
						Node:       node,
						ExecID:     id,
						Type:       process.Exec,
					}
					if match.ProcessKeys[i] != expected {
						t.Fatalf("got process key %+v, want %+v", match.ProcessKeys[i], expected)
					}
				}
			} else if len(match.ProcessKeys) != 1 || match.ProcessKeys[0].ExecID != "forward-valid" {
				t.Fatalf("unrelated process matched: %+v", match.ProcessKeys)
			}
		}
		if !maps.Equal(got, want) {
			t.Fatalf("got sequence alerts %v, want %v", got, want)
		}
	}

	sendAudit(sender, "audit-first", "forward")
	sendAudit(other, "other-cluster", "forward")
	sendProcess("earlier", "forward", podUID, container, at.Add(-time.Second))
	sendProcess("later", "forward", podUID, container, at.Add(time.Minute))
	sendProcess("wrong-uid", "forward", "old-uid", container, processAt)
	sendProcess("wrong-container", "forward", podUID, "sidecar", processAt)
	check(nil)

	sendProcess("forward-valid", "forward", podUID, container, processAt)
	want := map[string]exec.State{"audit-first": exec.StatePossible}
	check(want)

	sendProcess("reverse-valid", "reverse", "", "", processAt)
	sendAudit(sender, "process-first", "reverse")
	want["process-first"] = exec.StatePossible
	check(want, "reverse-valid")

	sendAudit(sender, "competing-audit", "reverse")
	want["process-first"] = exec.StateAmbiguous
	want["competing-audit"] = exec.StateAmbiguous
	check(want, "reverse-valid")

	// All three requests share a timestamp and a window, so the audit ID breaks the page tie.
	sendAudit(sender, "next-page", "reverse")
	want["next-page"] = exec.StateAmbiguous
	check(want, "reverse-valid")

	sendProcess("reverse-valid", "reverse", "", "", processAt)
	sendProcess("second-valid", "reverse", podUID, container, processAt)
	check(want, "reverse-valid", "second-valid")
}
