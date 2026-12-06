package tetragon

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/cilium/tetragon/api/v1/tetragon"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"
	"sigs.k8s.io/randfill"

	"cargowatch/internal/event/process"
	"cargowatch/internal/testpayload"
)

func TestReadTetragonSelectsContainerProcesses(t *testing.T) {
	at := time.Date(2026, 11, 21, 15, 1, 0, 0, time.UTC)
	filler := randfill.NewWithSeed(1)
	host := testpayload.NewProcess(filler, "host", nil)
	pod := &tetragon.Pod{
		Namespace: "demo",
		Name:      "app",
		Uid:       "pod-uid",
		Container: &tetragon.Container{
			Id: "containerd://one", Name: "service",
			Image: &tetragon.Image{Name: "app:1"},
		},
	}
	child := testpayload.NewProcess(filler, "child", pod)
	child.ParentExecId = "parent"
	child.Pid = wrapperspb.UInt32(42)
	child.Uid = wrapperspb.UInt32(0)
	child.Binary = "/bin/sh"
	child.Arguments = "discard-me"
	child.StartTime = timestamppb.New(at)
	payload := testpayload.Tetragon(t,
		testpayload.ProcessExec("worker", at, host),
		&tetragon.GetEventsResponse{
			NodeName: "worker",
			Time:     timestamppb.New(at),
			Event:    &tetragon.GetEventsResponse_ProcessKprobe{ProcessKprobe: &tetragon.ProcessKprobe{}},
		},
		testpayload.ProcessExec("worker", at.Add(123456789*time.Nanosecond), child),
	)

	batch, err := Read(strings.NewReader(payload), "demo-cluster", 4096)
	if err != nil {
		t.Fatal(err)
	}
	if len(batch.Records) != 1 || batch.Filtered != 2 || len(batch.Rejected) != 0 {
		t.Fatalf("unexpected batch: %+v", batch)
	}

	record := batch.Records[0]
	if record.Type != process.Exec || record.ClusterID != "demo-cluster" || record.Node != "worker" ||
		record.Namespace != "demo" || record.Pod != "app" || record.PodUID != "pod-uid" ||
		record.Container != "service" || record.ContainerID != "containerd://one" || record.ContainerImage != "app:1" ||
		record.ExecID != "child" || record.ParentExecID != "parent" || record.Binary != "/bin/sh" ||
		record.PID == nil || *record.PID != 42 || record.UID == nil || *record.UID != 0 ||
		record.OccurredAt.Nanosecond() != 123456789 || record.StartedAt == nil || record.ExitStatus != nil {
		t.Fatalf("unexpected runtime record: %+v", record)
	}

	data, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), "discard-me") {
		t.Fatal("raw process arguments leaked into the record")
	}
}
