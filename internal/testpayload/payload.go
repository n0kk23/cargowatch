// Package testpayload serializes typed webhook fixtures for tests.
package testpayload

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/cilium/tetragon/api/v1/tetragon"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/timestamppb"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	auditv1 "k8s.io/apiserver/pkg/apis/audit/v1"
	"sigs.k8s.io/randfill"
)

func Audit(t *testing.T, events ...auditv1.Event) string {
	t.Helper()
	data, err := json.Marshal(auditv1.EventList{
		APIVersion: auditv1.SchemeGroupVersion.String(),
		Kind:       "EventList",
		Items:      events,
	})
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func Tetragon(t *testing.T, events ...*tetragon.GetEventsResponse) string {
	t.Helper()
	var batch strings.Builder
	encoder := protojson.MarshalOptions{UseProtoNames: true}
	for _, event := range events {
		data, err := encoder.Marshal(event)
		if err != nil {
			t.Fatal(err)
		}
		if batch.Len() > 0 {
			batch.WriteByte('\n')
		}
		batch.Write(data)
	}
	return batch.String()
}

func ProcessExec(node string, at time.Time, process *tetragon.Process) *tetragon.GetEventsResponse {
	return &tetragon.GetEventsResponse{
		NodeName: node,
		Time:     timestamppb.New(at),
		Event: &tetragon.GetEventsResponse_ProcessExec{
			ProcessExec: &tetragon.ProcessExec{Process: process},
		},
	}
}

// NewAuditEvent fills an Audit v1 event and sets the metadata required by the webhook.
func NewAuditEvent(filler *randfill.Filler, id types.UID, requested, observed time.Time) auditv1.Event {
	var event auditv1.Event
	// Optional fields can contain arbitrary raw JSON, so generate only the non-pointer fields.
	filler.NilChance(1).Fill(&event)
	event.TypeMeta = metav1.TypeMeta{}
	event.Level = auditv1.LevelMetadata
	event.Stage = auditv1.StageResponseComplete
	event.AuditID = id
	event.RequestURI = "/api"
	event.Verb = "get"
	event.RequestReceivedTimestamp = metav1.NewMicroTime(requested)
	event.StageTimestamp = metav1.NewMicroTime(observed)
	return event
}

// NewProcess fills a process while leaving optional protobuf messages for the scenario.
func NewProcess(filler *randfill.Filler, execID string, pod *tetragon.Pod) *tetragon.Process {
	process := new(tetragon.Process)
	filler.NilChance(1).Fill(process)
	process.ExecId = execID
	process.Pod = pod
	return process
}
