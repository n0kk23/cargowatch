package config

import (
	"errors"
	"fmt"
	"math"
	"net"
	"time"

	"cargowatch/internal/account/keycloak"
	"cargowatch/internal/event/flow"
	"cargowatch/internal/ingest"
)

type Server struct {
	Database             Database
	Broker               Broker
	GRPC                 ingest.Config
	OIDC                 *keycloak.Config
	DetectionTimeout     time.Duration
	DetectionRulesFile   string
	AuditExecCommand     bool
	ExecNetworkFlowLimit int
	PodHistoryMaxWindow  time.Duration
	AlertStatusScanLimit int
}

type serverEnv struct {
	Database             databaseEnv
	Broker               brokerEnv
	GRPC                 grpcEnv
	OIDC                 oidcEnv
	AuthEnabled          string           `env:"CARGOWATCH_AUTH_ENABLED" envDefault:"true"`
	DetectionTimeout     positiveDuration `env:"CARGOWATCH_DETECTION_BATCH_TIMEOUT"`
	DetectionRulesFile   string           `env:"CARGOWATCH_DETECTION_RULES_FILE"`
	AuditExecCommand     bool             `env:"CARGOWATCH_AUDIT_CAPTURE_EXEC_COMMAND" envDefault:"false"`
	ExecNetworkFlowLimit int              `env:"CARGOWATCH_EXEC_NETWORK_FLOW_LIMIT" envDefault:"25"`
	PodHistoryMaxWindow  positiveDuration `env:"CARGOWATCH_POD_HISTORY_MAX_WINDOW" envDefault:"24h"`
	AlertStatusScanLimit int              `env:"CARGOWATCH_ALERT_STATUS_SCAN_LIMIT" envDefault:"500"`
}

type grpcEnv struct {
	Address         string           `env:"CARGOWATCH_GRPC_ADDR,required,notEmpty"`
	CertificatePath string           `env:"CARGOWATCH_GRPC_CERT,required,notEmpty"`
	KeyPath         envSecret        `env:"CARGOWATCH_GRPC_KEY,required,notEmpty"`
	ClientCAPath    string           `env:"CARGOWATCH_GRPC_CLIENT_CA,required,notEmpty"`
	ReadyTimeout    positiveDuration `env:"CARGOWATCH_GRPC_READY_TIMEOUT" envDefault:"5s"`
}

func LoadServer() (Server, error) {
	settings, err := readEnv[serverEnv]()
	if err != nil {
		return Server{}, err
	}
	return settings.config()
}

func (settings serverEnv) config() (Server, error) {
	var oidc *keycloak.Config
	switch settings.AuthEnabled {
	case "true":
		options, err := settings.OIDC.config()
		if err != nil {
			return Server{}, err
		}
		oidc = &options
	case "false":
	default:
		return Server{}, errors.New("CARGOWATCH_AUTH_ENABLED must be true or false")
	}

	database, err := settings.Database.config()
	if err != nil {
		return Server{}, err
	}
	broker, err := settings.Broker.config()
	if err != nil {
		return Server{}, err
	}
	if _, _, err := net.SplitHostPort(settings.GRPC.Address); err != nil {
		return Server{}, errors.New("CARGOWATCH_GRPC_ADDR must be a host:port address")
	}
	if settings.ExecNetworkFlowLimit < 1 || settings.ExecNetworkFlowLimit > flow.MaxPageSize {
		return Server{}, fmt.Errorf("CARGOWATCH_EXEC_NETWORK_FLOW_LIMIT must be between 1 and %d", flow.MaxPageSize)
	}
	if settings.AlertStatusScanLimit < 1 || settings.AlertStatusScanLimit == math.MaxInt {
		return Server{}, errors.New("invalid CARGOWATCH_ALERT_STATUS_SCAN_LIMIT")
	}

	return Server{
		Database: database,
		Broker:   broker,
		GRPC: ingest.Config{
			Address:         settings.GRPC.Address,
			CertificatePath: settings.GRPC.CertificatePath,
			KeyPath:         settings.GRPC.KeyPath.Secret,
			ClientCAPath:    settings.GRPC.ClientCAPath,
			ReadyTimeout:    time.Duration(settings.GRPC.ReadyTimeout),
		},
		OIDC:                 oidc,
		DetectionTimeout:     time.Duration(settings.DetectionTimeout),
		DetectionRulesFile:   settings.DetectionRulesFile,
		AuditExecCommand:     settings.AuditExecCommand,
		ExecNetworkFlowLimit: settings.ExecNetworkFlowLimit,
		PodHistoryMaxWindow:  time.Duration(settings.PodHistoryMaxWindow),
		AlertStatusScanLimit: settings.AlertStatusScanLimit,
	}, nil
}
