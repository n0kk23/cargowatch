//go:build integration

package ingest

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
	"uuid"

	"github.com/cilium/tetragon/api/v1/tetragon"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/clickhouse"
	"github.com/testcontainers/testcontainers-go/wait"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"
	"sigs.k8s.io/randfill"

	"cargowatch/internal/detection"
	"cargowatch/internal/event"
	"cargowatch/internal/event/alert"
	alertservice "cargowatch/internal/event/alert/service"
	"cargowatch/internal/event/audit"
	"cargowatch/internal/event/audit/kubernetes"
	auditservice "cargowatch/internal/event/audit/service"
	deploymentservice "cargowatch/internal/event/deployment/service"
	execservice "cargowatch/internal/event/exec/service"
	"cargowatch/internal/event/flow"
	flowservice "cargowatch/internal/event/flow/service"
	imageservice "cargowatch/internal/event/image/service"
	"cargowatch/internal/event/podsecurity"
	podsecurityservice "cargowatch/internal/event/podsecurity/service"
	"cargowatch/internal/event/process"
	processservice "cargowatch/internal/event/process/service"
	"cargowatch/internal/eventstore"
	"cargowatch/internal/eventstore/queries"
	"cargowatch/internal/httpapi"
	"cargowatch/internal/httpx"
	"cargowatch/internal/ingest/nats"
	"cargowatch/internal/ingest/service"
	ingestv1 "cargowatch/internal/ingest/v1"
	"cargowatch/internal/ingest/wire"
	"cargowatch/internal/secret"
	"cargowatch/internal/testpayload"
)

const exampleProcessRule = "example-process"

func TestConsumeLegacyStream(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()

	endpoint := containerEndpoint(t, ctx, "docker.io/library/nats:2.12-alpine", "4222/tcp",
		testcontainers.WithCmd("-js"),
		testcontainers.WithWaitStrategy(wait.ForLog("Server is ready")))
	url := "nats://" + endpoint
	conn, err := natsgo.Connect(url)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client, err := jetstream.New(conn)
	if err != nil {
		t.Fatal(err)
	}
	stream, err := client.CreateStream(ctx, jetstream.StreamConfig{
		Name:       "CARGOWATCH_INGEST_V1",
		Subjects:   []string{"cargowatch.ingest.v1.*.*"},
		Retention:  jetstream.LimitsPolicy,
		Storage:    jetstream.FileStorage,
		Discard:    jetstream.DiscardNew,
		MaxMsgs:    1,
		Duplicates: 2 * time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	broker, err := nats.Open(ctx, nats.Config{URL: secret.New(url)}, zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}
	defer broker.Close()

	batch := service.AcceptedBatch{
		ClusterID: uuid.MustParse("00000000-0000-0000-0002-000000000001"),
		Batch: service.Batch{
			ID:      service.BatchID(uuid.MustParse("00000000-0000-0000-0003-000000000001")),
			Source:  service.Audit,
			Payload: []byte(testpayload.Audit(t)),
		},
	}
	const legacyOrganization = "00000000-0000-0000-0001-000000000001"
	envelope := wire.EncodeAcceptedBatch(batch)
	legacyField := protowire.AppendTag(nil, 1, protowire.BytesType)
	envelope.ProtoReflect().SetUnknown(protowire.AppendString(legacyField, legacyOrganization))
	payload, err := proto.Marshal(envelope)
	if err != nil {
		t.Fatal(err)
	}
	subject := "cargowatch.ingest.v1." + legacyOrganization + "." + batch.ClusterID.String()
	if _, err := client.Publish(ctx, subject, payload); err != nil {
		t.Fatal(err)
	}
	worker, err := broker.OpenConsumer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	durable, err := stream.Consumer(ctx, "cargowatch_ingest")
	if err != nil {
		t.Fatal(err)
	}

	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		done <- worker.Run(runCtx, func(_ context.Context, accepted service.AcceptedBatch) error {
			if !proto.Equal(wire.EncodeAcceptedBatch(accepted), wire.EncodeAcceptedBatch(batch)) {
				t.Errorf("unexpected accepted batch: %v", accepted)
			}
			return nil
		}, zap.NewNop())
	}()
	defer func() {
		stop()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	waitForStreamMessages(t, ctx, stream, 0)
	poll(t, ctx, "legacy durable acknowledgment", func() bool {
		info, err := durable.Info(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return info.Delivered.Stream == 1 && info.NumAckPending == 0
	})
}

func checkAuditPersistence(
	t *testing.T,
	ctx context.Context,
	brokerURL string,
	client jetstream.JetStream,
	stream jetstream.Stream,
	sender, other ingestv1.Ingest_StreamClient,
	batch *ingestv1.Batch,
	first, second agentScope,
) {
	t.Helper()

	container, err := clickhouse.Run(ctx, "docker.io/clickhouse/clickhouse-server:26.8",
		clickhouse.WithDatabase("cargowatch"),
		clickhouse.WithUsername("cargowatch"),
		clickhouse.WithPassword("integration-only"),
	)
	testcontainers.CleanupContainer(t, container)
	if err != nil {
		t.Fatal(err)
	}
	dsn, err := container.ConnectionString(ctx)
	if err != nil {
		t.Fatal(err)
	}
	database, err := eventstore.ParseDSN(secret.New(dsn))
	if err != nil {
		t.Fatal(err)
	}
	db := eventstore.Open(database)
	t.Cleanup(func() { _ = db.Close() })

	rules := append(detection.BuiltinRules(), detection.Rule{
		ID:        exampleProcessRule,
		Source:    detection.Tetragon,
		Condition: fmt.Sprintf(`eventType == %q && binary == "/bin/example"`, process.Exec),
	}, detection.Rule{
		ID:        droppedFlowRule,
		Source:    detection.Hubble,
		Condition: fmt.Sprintf(`verdict == %q && destinationNamespace == "backend" && destinationPort == 443`, flow.Dropped),
	}, detection.Rule{
		ID:        podSecurityChangeRule,
		Source:    detection.PodSecurity,
		Condition: fmt.Sprintf(`!initial && %q in addedFields`, podsecurity.EphemeralContainer),
	})
	engine, err := detection.Compile(rules)
	if err != nil {
		t.Fatal(err)
	}
	core, logs := observer.New(zap.WarnLevel)
	detector := detection.NewService(engine, execservice.NewSequenceMatcher(db), db, 0, zap.New(core))
	processes := processservice.New(db, event.StoreTimeouts{Read: event.DefaultReadTimeout, Write: event.DefaultWriteTimeout})
	flows := flowservice.New(db, event.StoreTimeouts{Read: event.DefaultReadTimeout, Write: event.DefaultWriteTimeout})
	podSecurity := podsecurityservice.New(db, 5*time.Second)
	processor := NewProcessor(auditservice.New(db, event.StoreTimeouts{Read: event.DefaultReadTimeout, Write: event.DefaultWriteTimeout}), kubernetes.Reader{}, deploymentservice.New(db, event.StoreTimeouts{Read: event.DefaultReadTimeout, Write: event.DefaultWriteTimeout}), processes, flows, imageservice.New(db, event.StoreTimeouts{Read: event.DefaultReadTimeout, Write: event.DefaultWriteTimeout}), podSecurity, detector, zap.NewNop())
	broker, err := nats.Open(ctx, nats.Config{URL: secret.New(brokerURL)}, zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(broker.Close)
	worker, err := broker.OpenConsumer(ctx)
	if err != nil {
		t.Fatal(err)
	}

	durable, err := stream.Consumer(ctx, "cargowatch_ingest")
	if err != nil {
		t.Fatal(err)
	}
	settings := durable.CachedInfo().Config
	settings.AckWait = 3 * time.Second
	if _, err := stream.UpdateConsumer(ctx, settings); err != nil {
		t.Fatal(err)
	}

	runCtx, cancel := context.WithCancel(ctx)
	unavailable, saved := make(chan error, 1), make(chan struct{}, 1)
	stopped := make(chan error, 1)
	go func() {
		stopped <- worker.Run(runCtx, func(ctx context.Context, accepted service.AcceptedBatch) error {
			err := processor.Process(ctx, accepted)
			if err != nil {
				select {
				case unavailable <- err:
				default:
				}
				return err
			}

			// Stop after the database write, before the consumer can acknowledge it.
			cancel()
			saved <- struct{}{}
			return nil
		}, zap.NewNop())
	}()
	defer cancel()
	select {
	case <-unavailable:
	case <-ctx.Done():
		t.Fatal("consumer did not try the unavailable audit table")
	}
	if info, err := stream.Info(ctx); err != nil || info.State.Msgs != 2 {
		t.Fatalf("expected both messages to remain pending: %v %v", info, err)
	}
	if err := eventstore.Migrate(ctx, database); err != nil {
		t.Fatal(err)
	}
	select {
	case <-saved:
	case <-ctx.Done():
		t.Fatal("consumer did not retry the write after restoring the audit table")
	}
	if err := <-stopped; err != nil {
		t.Fatal(err)
	}
	if info, err := stream.Info(ctx); err != nil || info.State.Msgs != 2 {
		t.Fatalf("expected shutdown before the acknowledgment: %v %v", info, err)
	}

	resumedCtx, stopResumed := context.WithCancel(ctx)
	resumed := make(chan error, 1)
	go func() {
		resumed <- worker.Run(resumedCtx, processor.Process, zap.NewNop())
	}()
	defer func() {
		stopResumed()
		if err := <-resumed; err != nil {
			t.Error(err)
		}
	}()
	waitForStreamMessages(t, ctx, stream, 0)

	config := stream.CachedInfo().Config
	config.Duplicates = 250 * time.Millisecond
	if _, err := client.UpdateStream(ctx, config); err != nil {
		t.Fatal(err)
	}
	poll(t, ctx, "replay past the broker deduplication window", func() bool {
		if err := sender.Send(batch); err != nil {
			t.Fatal(err)
		}
		receipt, err := sender.Recv()
		if err != nil {
			t.Fatal(err)
		}
		return !receipt.GetDuplicate()
	})
	waitForStreamMessages(t, ctx, stream, 0)

	rejected := proto.CloneOf(batch)
	rejected.Id, rejected.Payload = "00000000-0000-0000-0003-000000000003", []byte("{")
	checkReceipt(t, sender, rejected, false)
	quarantine, err := client.Stream(ctx, "CARGOWATCH_INGEST_QUARANTINE_V1")
	if err != nil {
		t.Fatal(err)
	}
	waitForStreamMessages(t, ctx, quarantine, 1)
	waitForStreamMessages(t, ctx, stream, 0)
	stored, err := quarantine.GetMsg(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	var quarantined ingestv1.AcceptedBatch
	if err := proto.Unmarshal(stored.Data, &quarantined); err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(quarantined.GetBatch(), rejected) || stored.Header.Get("CargoWatch-Rejection") != "invalidBatch" {
		t.Fatalf("unexpected quarantined batch: %v", &quarantined)
	}

	following := proto.CloneOf(batch)
	following.Id = "00000000-0000-0000-0003-000000000004"
	checkReceipt(t, sender, following, false)
	waitForStreamMessages(t, ctx, stream, 0)

	alertDB, err := sql.Open("clickhouse", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = alertDB.Close() })
	alertQueries := queries.New(alertDB)
	auditAlerts, err := alertQueries.ListDetectionAlerts(ctx, queries.ListDetectionAlertsParams{ArgRule: "accepted-pods-exec"})
	if err != nil {
		t.Fatal(err)
	}
	if len(auditAlerts) != 2 {
		t.Fatalf("expected one audit alert per cluster: %+v", auditAlerts)
	}
	alertByCluster := make(map[string]queries.ListDetectionAlertsRow, len(auditAlerts))
	for _, alert := range auditAlerts {
		alertByCluster[alert.ClusterID] = alert
	}

	handler := httpapi.New(httpapi.Config{
		Alerts:      alertservice.New(db, nil, 0, event.StoreTimeouts{Read: event.DefaultReadTimeout, Write: event.DefaultAlertStatusTimeout}),
		Audit:       auditservice.New(db, event.StoreTimeouts{Read: event.DefaultReadTimeout, Write: event.DefaultWriteTimeout}),
		Runtime:     processes,
		Flows:       flows,
		PodSecurity: podSecurity,
		CheckReady:  db.Check,
	})
	checkFlowPersistence(t, ctx, stream, sender, handler, first, second)
	checkPodSecurityPersistence(t, ctx, stream, sender, handler, first, second)
	for _, scope := range []agentScope{first, second} {
		w := httptest.NewRecorder()
		path := "/v1/events?cluster_id=" + scope.cluster.String()
		handler.ServeHTTP(w, httptest.NewRequestWithContext(ctx, http.MethodGet, path, nil))
		var page httpx.EventPage[audit.Event]
		if err := json.Unmarshal(w.Body.Bytes(), &page); err != nil {
			t.Fatal(err)
		}
		if w.Code != http.StatusOK || len(page.Items) != 1 ||
			page.Items[0].AuditID != "audit-a" || page.Items[0].ClusterID != scope.cluster.String() {
			t.Fatalf("unexpected audit history for %s: %d %s", scope.cluster, w.Code, w.Body)
		}
		alert := alertByCluster[scope.cluster.String()]
		var key audit.Key
		if err := json.Unmarshal([]byte(alert.EventKey), &key); err != nil {
			t.Fatal(err)
		}
		if alert.Source != string(detection.KubernetesAudit) || key != page.Items[0].CursorKey() {
			t.Fatalf("unexpected audit alert for %s: %+v", scope.cluster, alert)
		}
	}
	checkRuntimePersistence(t, ctx, stream, sender, handler, first, second)

	processAlerts, err := alertQueries.ListDetectionAlerts(ctx, queries.ListDetectionAlertsParams{ArgRule: exampleProcessRule})
	if err != nil {
		t.Fatal(err)
	}
	if len(processAlerts) != 1 || processAlerts[0].Source != string(detection.Tetragon) ||
		processAlerts[0].ClusterID != first.cluster.String() {
		t.Fatalf("expected one process alert in the first cluster: %+v", processAlerts)
	}
	checkExecSequences(t, ctx, stream, sender, other, alertQueries, first.cluster.String())

	if _, err := alertDB.ExecContext(ctx, "RENAME TABLE cargowatch_detection_alerts TO offline_detection_alerts"); err != nil {
		t.Fatal(err)
	}
	checkAlertsReadiness := func(want int) {
		t.Helper()
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequestWithContext(ctx, http.MethodGet, "/readyz", nil))
		if response.Code != want {
			t.Fatalf("readiness = %d, want %d, body = %s", response.Code, want, response.Body)
		}
	}
	checkAlertsReadiness(http.StatusServiceUnavailable)
	const failedAlertAuditID = "audit-with-unavailable-alerts"
	at := time.Date(2026, time.December, 12, 12, 0, 0, 0, time.UTC)
	failedAlert := &ingestv1.Batch{
		Id:      "00000000-0000-0000-0003-000000000007",
		Source:  ingestv1.Source_SOURCE_KUBERNETES_AUDIT,
		Payload: []byte(testpayload.Audit(t, execAuditEvent(failedAlertAuditID, at))),
	}
	checkReceipt(t, sender, failedAlert, false)
	poll(t, ctx, "first alert write failure", func() bool {
		return logs.FilterMessage("Detection alerts could not be stored").Len() > 0
	})
	waitForStreamMessages(t, ctx, stream, 1)
	audits := auditservice.New(db, event.StoreTimeouts{Read: event.DefaultReadTimeout, Write: event.DefaultWriteTimeout})
	page, err := audits.List(ctx, audit.Query{ClusterID: first.cluster.String(), Limit: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 1 || page.Items[0].AuditID != failedAlertAuditID {
		t.Fatalf("audit event was lost after an alert write failure: %+v", page.Items)
	}
	if _, err := alertDB.ExecContext(ctx, "RENAME TABLE offline_detection_alerts TO cargowatch_detection_alerts"); err != nil {
		t.Fatal(err)
	}
	checkAlertsReadiness(http.StatusOK)
	waitForStreamMessages(t, ctx, stream, 0)

	// The agent sent the batch once. JetStream retried it after the alert table recovered.
	recovered, err := alertQueries.ListDetectionAlerts(ctx, queries.ListDetectionAlertsParams{ArgRule: "accepted-pods-exec"})
	if err != nil {
		t.Fatal(err)
	}
	recoveredKey := page.Items[0].CursorKey()
	matches := 0
	for _, alert := range recovered {
		var key audit.Key
		if err := json.Unmarshal([]byte(alert.EventKey), &key); err != nil {
			t.Fatal(err)
		}
		if key == recoveredKey && alert.ClusterID == first.cluster.String() {
			matches++
		}
	}
	if matches != 1 {
		t.Fatalf("got %d alerts for the retried event, want 1", matches)
	}
	page, err = audits.List(ctx, audit.Query{ClusterID: first.cluster.String(), Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 2 || page.Items[0].CursorKey() != recoveredKey ||
		page.Items[1].AuditID == failedAlertAuditID {
		t.Fatalf("retried event was missing or duplicated: %+v", page.Items)
	}
}

const podSecurityChangeRule = "test-pod-security-change"

func checkPodSecurityPersistence(t *testing.T, ctx context.Context, stream jetstream.Stream, sender ingestv1.Ingest_StreamClient, handler http.Handler, first, second agentScope) {
	t.Helper()

	initialID := uuid.MustParse("00000000-0000-0000-0011-000000000001")
	changeID := uuid.MustParse("00000000-0000-0000-0011-000000000002")
	observation := podsecurity.Observation{
		Node:       "worker",
		Namespace:  "demo",
		Pod:        "workload",
		PodUID:     "67ca37a2-4e63-4a0d-a76d-ecbbc599b92e",
		ObservedAt: time.Date(2026, time.December, 14, 12, 0, 0, 0, time.UTC),
		Initial:    true,
		Added:      []podsecurity.Finding{{Field: podsecurity.HostPID}},
		Removed:    []podsecurity.Finding{},
	}
	send := func(id uuid.UUID, observation podsecurity.Observation) {
		t.Helper()
		payload, err := json.Marshal(observation)
		if err != nil {
			t.Fatal(err)
		}
		checkReceipt(t, sender, &ingestv1.Batch{
			Id: id.String(), Source: ingestv1.Source_SOURCE_KUBERNETES_POD_SECURITY, Payload: payload,
		}, false)
		waitForStreamMessages(t, ctx, stream, 0)
	}
	send(initialID, observation)
	observation.Initial = false
	observation.Added = []podsecurity.Finding{{
		Field:         podsecurity.EphemeralContainer,
		Name:          new("debug"),
		ContainerKind: new(podsecurity.Ephemeral),
	}}
	send(changeID, observation)

	list := func(cluster uuid.UUID, extra string) httpx.EventPage[podsecurity.Event] {
		t.Helper()
		w := httptest.NewRecorder()
		path := "/v1/pods/security?cluster_id=" + cluster.String() + "&namespace=demo&limit=1" + extra
		handler.ServeHTTP(w, httptest.NewRequestWithContext(ctx, http.MethodGet, path, nil))
		var page httpx.EventPage[podsecurity.Event]
		if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &page) != nil {
			t.Fatalf("unexpected Pod security response: %d %s", w.Code, w.Body)
		}
		return page
	}
	latest := list(first.cluster, "&pod_uid="+observation.PodUID)
	if len(latest.Items) != 1 || latest.Items[0].ID != changeID || latest.Items[0].ClusterID != first.cluster ||
		latest.Items[0].Initial || len(latest.Items[0].Added) != 1 || latest.Items[0].Added[0].Field != podsecurity.EphemeralContainer ||
		latest.NextCursor == "" {
		t.Fatalf("unexpected Pod security change: %+v", latest)
	}
	earlier := list(first.cluster, "&cursor="+latest.NextCursor)
	if len(earlier.Items) != 1 || earlier.Items[0].ID != initialID || !earlier.Items[0].Initial || earlier.NextCursor != "" {
		t.Fatalf("unexpected initial Pod security observation: %+v", earlier)
	}
	if isolated := list(second.cluster, ""); len(isolated.Items) != 0 {
		t.Fatalf("Pod security observations crossed cluster boundaries: %+v", isolated)
	}

	listAlerts := func(cluster uuid.UUID) []alert.Event {
		t.Helper()
		w := httptest.NewRecorder()
		path := "/v1/alerts?cluster_id=" + cluster.String() + "&rule_id=" + podSecurityChangeRule
		handler.ServeHTTP(w, httptest.NewRequestWithContext(ctx, http.MethodGet, path, nil))
		var page httpx.EventPage[alert.Event]
		if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &page) != nil {
			t.Fatalf("unexpected Pod security alerts response: %d %s", w.Code, w.Body)
		}
		return page.Items
	}
	alerts := listAlerts(first.cluster)
	if len(alerts) != 1 || alerts[0].Source != detection.PodSecurity || alerts[0].PodSecurity == nil ||
		alerts[0].PodSecurity.ID != changeID || alerts[0].PodSecurity.PodUID != observation.PodUID {
		t.Fatalf("unexpected Pod security alert or evidence: %+v", alerts)
	}
	if isolated := listAlerts(second.cluster); len(isolated) != 0 {
		t.Fatalf("Pod security alerts crossed cluster boundaries: %+v", isolated)
	}
}

func checkRuntimePersistence(t *testing.T, ctx context.Context, stream jetstream.Stream, sender ingestv1.Ingest_StreamClient, handler http.Handler, first, second agentScope) {
	t.Helper()

	at := time.Date(2026, time.December, 9, 10, 0, 0, 0, time.UTC)
	pod := &tetragon.Pod{Namespace: "default", Name: "example", Uid: "pod-uid"}
	proc := testpayload.NewProcess(randfill.NewWithSeed(2), "exec-a", pod)
	proc.Binary = "/bin/example"
	proc.Pid = wrapperspb.UInt32(42)
	exec := testpayload.ProcessExec("worker-a", at, proc)
	exit := &tetragon.GetEventsResponse{
		NodeName: "worker-a",
		Time:     timestamppb.New(at.Add(time.Second)),
		Event: &tetragon.GetEventsResponse_ProcessExit{
			ProcessExit: &tetragon.ProcessExit{Process: proc, Status: 7},
		},
	}
	batch := &ingestv1.Batch{
		Id:      "00000000-0000-0000-0003-000000000005",
		Source:  ingestv1.Source_SOURCE_TETRAGON,
		Payload: []byte(testpayload.Tetragon(t, exec, exit)),
	}
	checkReceipt(t, sender, batch, false)
	waitForStreamMessages(t, ctx, stream, 0)
	// A new transport batch holding the same events also deduplicates in ClickHouse.
	replay := proto.CloneOf(batch)
	replay.Id = "00000000-0000-0000-0003-000000000006"
	checkReceipt(t, sender, replay, false)
	waitForStreamMessages(t, ctx, stream, 0)

	for _, scope := range []agentScope{first, second} {
		w := httptest.NewRecorder()
		path := "/v1/runtime/events?cluster_id=" + scope.cluster.String()
		handler.ServeHTTP(w, httptest.NewRequestWithContext(ctx, http.MethodGet, path, nil))
		var page httpx.EventPage[process.Event]
		if err := json.Unmarshal(w.Body.Bytes(), &page); err != nil {
			t.Fatal(err)
		}
		if w.Code != http.StatusOK {
			t.Fatalf("unexpected runtime status: %d %s", w.Code, w.Body)
		}
		if scope == second {
			if len(page.Items) != 0 {
				t.Fatalf("runtime events leaked to the second cluster: %s", w.Body)
			}
			continue
		}
		if len(page.Items) != 2 || page.Items[0].Type != process.Exit || page.Items[1].Type != process.Exec ||
			page.Items[0].ExitStatus == nil || *page.Items[0].ExitStatus != 7 {
			t.Fatalf("unexpected runtime history: %s", w.Body)
		}
		for _, item := range page.Items {
			if item.ClusterID != scope.cluster.String() || item.ExecID != "exec-a" || item.Node != "worker-a" ||
				item.PodUID != pod.Uid || item.Binary != proc.Binary || item.PID == nil || *item.PID != 42 {
				t.Fatalf("unexpected runtime record: %+v", item)
			}
		}
	}
}

func waitForStreamMessages(t *testing.T, ctx context.Context, stream jetstream.Stream, count uint64) {
	t.Helper()
	poll(t, ctx, fmt.Sprintf("%s to have %d messages", stream.CachedInfo().Config.Name, count), func() bool {
		info, err := stream.Info(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return info.State.Msgs == count
	})
}

func poll(t *testing.T, ctx context.Context, description string, condition func() bool) {
	t.Helper()
	tick := time.NewTicker(25 * time.Millisecond)
	defer tick.Stop()
	for !condition() {
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %s: %v", description, ctx.Err())
		}
	}
}
