//go:build integration

package kafka

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
	testkafka "github.com/testcontainers/testcontainers-go/modules/kafka"
	"github.com/twmb/franz-go/pkg/kerr"
	"go.uber.org/zap"

	"cargowatch/internal/ingest/service"
	"cargowatch/internal/secret"
	"cargowatch/internal/testpayload"
)

func TestKafkaSecureDelivery(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), kafkaTestTimeout)
	defer cancel()
	addresses, caFile := startSecureKafka(t, ctx)
	config := ConnectionConfig{
		Addresses:     addresses,
		TLSEnabled:    true,
		CAFile:        caFile,
		SASLMechanism: Plain,
		Username:      secret.New(kafkaTestUsername),
		Password:      secret.New(kafkaTestPassword),
	}
	connection, err := PrepareConnection(config)
	if err != nil {
		t.Fatal(err)
	}
	broker, err := Open(ctx, connection, TopicsConfig{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer broker.Close()
	consumer, err := OpenConsumer(ctx, connection, ConsumerConfig{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	if err := consumer.Check(ctx); err != nil {
		t.Fatal(err)
	}

	batch := service.AcceptedBatch{
		ClusterID: uuid.MustParse("00000000-0000-0000-0000-000000000011"),
		Batch: service.Batch{
			ID:      service.BatchID(uuid.MustParse("00000000-0000-0000-0000-000000000012")),
			Source:  service.Audit,
			Payload: []byte(testpayload.Audit(t)),
		},
	}
	if _, err := broker.Publish(ctx, batch); err != nil {
		t.Fatal(err)
	}
	marker := batch
	marker.Batch.ID = service.BatchID(uuid.MustParse("00000000-0000-0000-0000-000000000013"))
	if _, err := broker.Publish(ctx, marker); err != nil {
		t.Fatal(err)
	}
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	received, reachedMarker := false, false
	err = consumer.Run(runCtx, func(_ context.Context, got service.AcceptedBatch) error {
		if got.Batch.ID == marker.Batch.ID {
			reachedMarker = true
			stop()
			return context.Canceled
		}
		received = got.ClusterID == batch.ClusterID && got.Batch.ID == batch.Batch.ID &&
			got.Batch.Source == batch.Batch.Source && bytes.Equal(got.Batch.Payload, batch.Batch.Payload)
		return nil
	}, zap.NewNop())
	if err != nil || !received || !reachedMarker {
		t.Fatalf("receive batch over TLS and SASL: matched=%t, reached marker=%t, err=%v", received, reachedMarker, err)
	}

	for _, mechanism := range []SASLMechanism{SCRAM256, SCRAM512} {
		t.Run(string(mechanism), func(t *testing.T) {
			scramConfig := config
			scramConfig.SASLMechanism = mechanism
			connection, err := PrepareConnection(scramConfig)
			if err != nil {
				t.Fatal(err)
			}
			broker, err := Open(ctx, connection, TopicsConfig{}, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer broker.Close()
			consumer, err := OpenConsumer(ctx, connection, ConsumerConfig{}, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer consumer.Close()
			if err := consumer.Check(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := broker.Publish(ctx, batch); err != nil {
				t.Fatal(err)
			}
		})
	}

	t.Run("wrong password", func(t *testing.T) {
		const wrongPassword = "wrong-probe-password"
		rejected := config
		rejected.Password = secret.New(wrongPassword)
		connection, err := PrepareConnection(rejected)
		if err != nil {
			t.Fatal(err)
		}
		broker, err := Open(ctx, connection, TopicsConfig{}, nil)
		if broker != nil {
			broker.Close()
		}
		if !errors.Is(err, kerr.SaslAuthenticationFailed) || strings.Contains(err.Error(), wrongPassword) {
			t.Fatalf("expected redacted SASL authentication failure, got %v", err)
		}
	})

	t.Run("untrusted certificate", func(t *testing.T) {
		rejected := config
		rejected.CAFile = ""
		connection, err := PrepareConnection(rejected)
		if err != nil {
			t.Fatal(err)
		}
		broker, err := Open(ctx, connection, TopicsConfig{}, nil)
		if broker != nil {
			broker.Close()
		}
		if err == nil || !strings.Contains(err.Error(), "Kafka TLS certificate verification failed") {
			t.Fatalf("expected TLS certificate verification failure, got %v", err)
		}
	})
}

const (
	kafkaTestUsername = "probe"
	kafkaTestPassword = "probe-password"
)

func startSecureKafka(t *testing.T, ctx context.Context) ([]string, string) {
	t.Helper()
	provider, err := testcontainers.NewDockerProvider()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = provider.Close() }()
	host, err := provider.DaemonHost(ctx)
	if err != nil {
		t.Fatal(err)
	}
	certificate, key := kafkaCertificate(t, host)
	caFile := filepath.Join(t.TempDir(), "kafka-ca.pem")
	if err := os.WriteFile(caFile, certificate, 0o600); err != nil {
		t.Fatal(err)
	}

	const (
		keystore  = "/tmp/cargowatch-kafka.pem"
		scramJAAS = "org.apache.kafka.common.security.scram.ScramLoginModule required;"
	)
	// The module advertises its mapped host port with the PLAINTEXT listener name.
	// Keep that name and map it to SASL_SSL, while retaining the internal listener.
	container, err := testkafka.Run(ctx, kafkaTestImage,
		testcontainers.WithFiles(testcontainers.ContainerFile{
			Reader:            bytes.NewReader(append(key, certificate...)),
			ContainerFilePath: keystore,
			FileMode:          0o444,
		}),
		testcontainers.WithEnv(map[string]string{
			"KAFKA_AUTO_CREATE_TOPICS_ENABLE":                                  "false",
			"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP":                             "BROKER:PLAINTEXT,PLAINTEXT:SASL_SSL,CONTROLLER:PLAINTEXT",
			"KAFKA_SSL_KEYSTORE_TYPE":                                          "PEM",
			"KAFKA_SSL_KEYSTORE_LOCATION":                                      keystore,
			"KAFKA_SASL_ENABLED_MECHANISMS":                                    "PLAIN,SCRAM-SHA-256,SCRAM-SHA-512",
			"KAFKA_LISTENER_NAME_PLAINTEXT_PLAIN_SASL_JAAS_CONFIG":             `org.apache.kafka.common.security.plain.PlainLoginModule required user_` + kafkaTestUsername + `="` + kafkaTestPassword + `";`,
			"KAFKA_LISTENER_NAME_PLAINTEXT_SCRAM___SHA___256_SASL_JAAS_CONFIG": scramJAAS,
			"KAFKA_LISTENER_NAME_PLAINTEXT_SCRAM___SHA___512_SASL_JAAS_CONFIG": scramJAAS,
		}),
	)
	if container != nil {
		testcontainers.CleanupContainer(t, container)
	}
	if err != nil {
		t.Fatal(err)
	}
	// Kafka accepts only one credential change per user in each request.
	for _, mechanism := range []SASLMechanism{SCRAM256, SCRAM512} {
		userConfig := string(mechanism) + "=[password=" + kafkaTestPassword + "]"
		command := []string{"kafka-configs", "--bootstrap-server", "localhost:9092",
			"--alter", "--add-config", userConfig, "--entity-type", "users", "--entity-name", kafkaTestUsername}
		exitCode, output, err := container.Exec(ctx, command, tcexec.Multiplexed())
		if err != nil {
			t.Fatal(err)
		}
		if exitCode != 0 {
			diagnostic, _ := io.ReadAll(output)
			t.Fatalf("add Kafka SCRAM credentials: exit code %d, output %s", exitCode, diagnostic)
		}
	}
	addresses, err := container.Brokers(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return addresses, caFile
}

func kafkaCertificate(t *testing.T, host string) ([]byte, []byte) {
	t.Helper()
	privateKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	cert := x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "CargoWatch test Kafka"},
		NotBefore:             time.Date(2020, time.January, 1, 0, 0, 0, 0, time.UTC),
		NotAfter:              time.Date(2100, time.January, 1, 0, 0, 0, 0, time.UTC),
		BasicConstraintsValid: true,
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	if ip := net.ParseIP(host); ip != nil {
		cert.IPAddresses = []net.IP{ip}
	} else {
		cert.DNSNames = []string{host}
	}
	der, err := x509.CreateCertificate(rand.Reader, &cert, &cert, &privateKey.PublicKey, privateKey)
	if err != nil {
		t.Fatal(err)
	}
	key, err := x509.MarshalPKCS8PrivateKey(privateKey)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key})
}
