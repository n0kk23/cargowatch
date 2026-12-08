//go:build integration

package ingest

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"sigs.k8s.io/randfill"

	"cargowatch/internal/ingest/nats"
	"cargowatch/internal/ingest/service"
	ingestv1 "cargowatch/internal/ingest/v1"
	"cargowatch/internal/testpayload"
)

func TestStreamDelivery(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()

	brokerEndpoint := containerEndpoint(t, ctx, "docker.io/library/nats:2.12-alpine", "4222/tcp",
		testcontainers.WithCmd("-js"),
		testcontainers.WithWaitStrategy(wait.ForLog("Server is ready")))
	const firstAgent = "00000000-0000-0000-0000-000000000001"
	const secondAgent = "00000000-0000-0000-0000-000000000002"
	ca := newTestCA(t)
	serverCert, serverKey := ca.issue(t, 2, "")
	firstCert := ca.client(t, 3, firstAgent)
	secondCert := ca.client(t, 4, secondAgent)

	dir := t.TempDir()
	config := Config{
		Address:         "127.0.0.1:0",
		CertificatePath: writeFixture(t, dir, "server.pem", serverCert),
		KeyPath:         writeFixture(t, dir, "server-key.pem", serverKey),
		ClientCAPath:    writeFixture(t, dir, "ca.pem", ca.pem),
	}

	brokerURL := "nats://" + brokerEndpoint
	conn, err := natsgo.Connect(brokerURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client, err := jetstream.New(conn)
	if err != nil {
		t.Fatal(err)
	}

	first := agentScope{
		organization: uuid.MustParse("00000000-0000-0000-0001-000000000001"),
		cluster:      uuid.MustParse("00000000-0000-0000-0002-000000000001"),
	}
	second := agentScope{
		organization: uuid.MustParse("00000000-0000-0000-0001-000000000002"),
		cluster:      uuid.MustParse("00000000-0000-0000-0002-000000000002"),
	}
	registry := testRegistry{uuid.MustParse(firstAgent): first, uuid.MustParse(secondAgent): second}
	replicaA, stopA := startReplica(t, ctx, config, registry, brokerURL)
	replicaB, _ := startReplica(t, ctx, config, registry, brokerURL)
	brokerStream, err := client.Stream(ctx, "CARGOWATCH_INGEST_V1")
	if err != nil {
		t.Fatal(err)
	}

	brokerConfig := brokerStream.CachedInfo().Config
	brokerConfig.MaxMsgs = 2
	if _, err := client.UpdateStream(ctx, brokerConfig); err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM([]byte(ca.pem)) {
		t.Fatal("invalid test CA")
	}

	at := time.Date(2026, time.December, 7, 12, 0, 0, 0, time.UTC)
	event := testpayload.NewAuditEvent(randfill.NewWithSeed(1), "audit-a", at, at.Add(time.Second))
	batch := &ingestv1.Batch{
		Id:      "00000000-0000-0000-0003-000000000001",
		Source:  ingestv1.Source_SOURCE_KUBERNETES_AUDIT,
		Payload: []byte(testpayload.Audit(t, event)),
	}
	a := openStream(t, ctx, replicaA, roots, firstCert)
	checkReceipt(t, a, batch, false)
	stopA()
	if _, err := a.Recv(); status.Code(err) != codes.Unavailable {
		t.Fatalf("after stopping replica A, got %v, want Unavailable", err)
	}

	retry := openStream(t, ctx, replicaB, roots, firstCert)
	checkReceipt(t, retry, batch, true)
	b := openStream(t, ctx, replicaB, roots, secondCert)
	checkReceipt(t, b, batch, false)

	for i, scope := range []agentScope{first, second} {
		stored, err := brokerStream.GetMsg(ctx, uint64(i+1))
		if err != nil {
			t.Fatal(err)
		}
		var accepted ingestv1.AcceptedBatch
		if err := proto.Unmarshal(stored.Data, &accepted); err != nil {
			t.Fatal(err)
		}
		if accepted.GetOrganizationId() != scope.organization.String() || accepted.GetClusterId() != scope.cluster.String() ||
			!proto.Equal(accepted.GetBatch(), batch) || stored.Subject != "cargowatch.ingest.v1."+scope.organization.String()+"."+scope.cluster.String() {
			t.Fatalf("unexpected message for scope %v: %v", scope, &accepted)
		}
	}

	distinct := proto.CloneOf(batch)
	distinct.Id = "00000000-0000-0000-0003-000000000002"
	checkStreamError(t, b, distinct, codes.Unavailable)

	checkStreamError(t, openStream(t, ctx, replicaB, roots, nil), batch, codes.Unavailable)
	distinct.Source = ingestv1.Source_SOURCE_TETRAGON
	checkStreamError(t, openStream(t, ctx, replicaB, roots, firstCert), distinct, codes.InvalidArgument)
	distinct.Source = ingestv1.Source_SOURCE_CILIUM_HUBBLE
	checkStreamError(t, openStream(t, ctx, replicaB, roots, firstCert), distinct, codes.InvalidArgument)

	t.Run("audit persistence", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		stream := openStream(t, ctx, replicaB, roots, firstCert)
		checkAuditPersistence(t, ctx, brokerURL, client, brokerStream, stream, batch, first, second)
	})
}

type agentScope struct {
	organization uuid.UUID
	cluster      uuid.UUID
}

type testRegistry map[uuid.UUID]agentScope

func (r testRegistry) FindEnabledAgentScope(_ context.Context, id uuid.UUID) (uuid.UUID, uuid.UUID, error) {
	scope := r[id]
	return scope.organization, scope.cluster, nil
}

func startReplica(t *testing.T, ctx context.Context, config Config, registry service.AgentRegistry, brokerURL string) (string, func()) {
	t.Helper()

	broker, err := nats.Open(ctx, brokerURL, "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(broker.Close)

	replica, err := Open(ctx, config, service.New(registry, broker), zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := replica.Run(runCtx); err != nil {
			t.Error(err)
		}
	}()
	stop := func() {
		cancel()
		<-done
	}
	t.Cleanup(stop)
	return replica.listener.Addr().String(), stop
}

func openStream(t *testing.T, ctx context.Context, address string, roots *x509.CertPool, cert *tls.Certificate) ingestv1.Ingest_StreamClient {
	t.Helper()

	config := &tls.Config{MinVersion: tls.VersionTLS13, ServerName: "localhost", RootCAs: roots}
	if cert != nil {
		config.Certificates = []tls.Certificate{*cert}
	}
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(credentials.NewTLS(config)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	stream, err := ingestv1.NewIngestClient(conn).Stream(ctx)
	if err != nil && status.Code(err) != codes.Unavailable {
		t.Fatal(err)
	}
	return stream
}

func checkReceipt(t *testing.T, stream ingestv1.Ingest_StreamClient, batch *ingestv1.Batch, duplicate bool) {
	t.Helper()

	if err := stream.Send(batch); err != nil {
		t.Fatal(err)
	}
	receipt, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if receipt.GetId() != batch.GetId() || receipt.GetDuplicate() != duplicate {
		t.Fatalf("unexpected receipt: %v", receipt)
	}
}

func checkStreamError(t *testing.T, stream ingestv1.Ingest_StreamClient, batch *ingestv1.Batch, want codes.Code) {
	t.Helper()

	if stream == nil {
		if want != codes.Unavailable {
			t.Fatal("stream failed before sending batch")
		}
		return
	}
	if err := stream.Send(batch); err != nil && !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	if receipt, err := stream.Recv(); status.Code(err) != want {
		t.Fatalf("receipt = %v, error = %v, want %v", receipt, err, want)
	}
}

func containerEndpoint(t *testing.T, ctx context.Context, image, port string, options ...testcontainers.ContainerCustomizer) string {
	t.Helper()

	container, err := testcontainers.Run(ctx, image, append(options, testcontainers.WithExposedPorts(port))...)
	testcontainers.CleanupContainer(t, container)
	if err != nil {
		t.Fatal(err)
	}
	endpoint, err := container.PortEndpoint(ctx, port, "")
	if err != nil {
		t.Fatal(err)
	}
	return endpoint
}

var (
	fixtureStart = time.Date(2020, time.January, 1, 0, 0, 0, 0, time.UTC)
	fixtureEnd   = time.Date(2099, time.January, 1, 0, 0, 0, 0, time.UTC)
)

type testCA struct {
	cert *x509.Certificate
	key  ed25519.PrivateKey
	pem  string
}

func newTestCA(t *testing.T) testCA {
	t.Helper()

	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "CargoWatch integration CA"},
		NotBefore:             fixtureStart,
		NotAfter:              fixtureEnd,
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	key := fixtureKey(1)
	der, err := x509.CreateCertificate(rand.Reader, template, template, key.Public(), key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return testCA{cert: cert, key: key, pem: encodePEM("CERTIFICATE", der)}
}

func (ca testCA) issue(t *testing.T, serial int64, agent string) (string, string) {
	t.Helper()

	template := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		NotBefore:    fixtureStart,
		NotAfter:     fixtureEnd,
		KeyUsage:     x509.KeyUsageDigitalSignature,
	}
	if agent == "" {
		template.DNSNames = []string{"localhost"}
		template.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
	} else {
		uri, err := url.Parse(agentURIPrefix + agent)
		if err != nil {
			t.Fatal(err)
		}
		template.URIs = []*url.URL{uri}
		template.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	}

	key := fixtureKey(byte(serial))
	der, err := x509.CreateCertificate(rand.Reader, template, ca.cert, key.Public(), ca.key)
	if err != nil {
		t.Fatal(err)
	}
	encodedKey, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return encodePEM("CERTIFICATE", der), encodePEM("PRIVATE KEY", encodedKey)
}

func (ca testCA) client(t *testing.T, serial int64, agent string) *tls.Certificate {
	t.Helper()

	cert, key := ca.issue(t, serial, agent)
	pair, err := tls.X509KeyPair([]byte(cert), []byte(key))
	if err != nil {
		t.Fatal(err)
	}
	return &pair
}

func fixtureKey(index byte) ed25519.PrivateKey {
	var seed [ed25519.SeedSize]byte
	seed[0] = index
	return ed25519.NewKeyFromSeed(seed[:])
}

func encodePEM(kind string, der []byte) string {
	return string(pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der}))
}

func writeFixture(t *testing.T, dir, name, content string) string {
	t.Helper()

	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}
