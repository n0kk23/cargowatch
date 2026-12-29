package config

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"net"
	"strings"
	"time"
	"unicode"

	"cargowatch/internal/account/oidc"
	clusterservice "cargowatch/internal/cluster/service"
	"cargowatch/internal/event"
	"cargowatch/internal/event/flow"
	"cargowatch/internal/ingest"
	ingestservice "cargowatch/internal/ingest/service"
	"cargowatch/internal/secret"
)

const minHTTPImportTokenBytes = 32 // minimum length in bytes when HTTP import is enabled

type Server struct {
	InitialAlertsEnabled  bool
	Alertmanager          *Alertmanager
	Database              Database
	Broker                Broker
	GRPC                  ingest.Config
	OIDC                  *oidc.Config
	OIDCAdminGroup        string
	HTTPImportToken       secret.Secret
	EventStoreTimeouts    event.StoreTimeouts
	AlertStatusTimeout    time.Duration
	RegistryTimeout       time.Duration
	IngestAcceptTimeout   time.Duration
	HTTP                  HTTP
	DetectionTimeout      time.Duration
	DetectionRulesFile    string
	AuditExecCommand      bool
	ExecNetworkFlowLimit  int
	ExecSequenceQuerySize int
	PodHistoryMaxWindow   time.Duration
	IncidentMaxAlerts     int
	AlertStatusScanLimit  int
	IngestProgressTimeout time.Duration
	ReportStaleIntervals  int32
	PodSecurityDBTimeout  time.Duration

	DetectionPreviewMaxWindow time.Duration
	DetectionPreviewTimeout   time.Duration
	DetectionPreviewMaxEvents int
}

type HTTP struct {
	MetricsEnabled       bool
	MetricsBrokerTimeout time.Duration
	ReadyTimeout         time.Duration
	ReadHeaderTimeout    time.Duration
	ReadTimeout          time.Duration
	WriteTimeout         time.Duration
	IdleTimeout          time.Duration
	ShutdownTimeout      time.Duration
}

type httpEnv struct {
	MetricsEnabled bool `env:"CARGOWATCH_METRICS_ENABLED" envDefault:"false"`
	// Decode the broker timeout only when the metrics endpoint is enabled.
	MetricsBrokerTimeout string           `env:"CARGOWATCH_METRICS_BROKER_TIMEOUT" envDefault:"1s"`
	ReadyTimeout         positiveDuration `env:"CARGOWATCH_READINESS_TIMEOUT" envDefault:"2s"`
	ReadHeaderTimeout    positiveDuration `env:"CARGOWATCH_HTTP_READ_HEADER_TIMEOUT" envDefault:"5s"`
	ReadTimeout          positiveDuration `env:"CARGOWATCH_HTTP_READ_TIMEOUT" envDefault:"10s"`
	WriteTimeout         positiveDuration `env:"CARGOWATCH_HTTP_WRITE_TIMEOUT" envDefault:"15s"`
	IdleTimeout          positiveDuration `env:"CARGOWATCH_HTTP_IDLE_TIMEOUT" envDefault:"30s"`
	ShutdownTimeout      positiveDuration `env:"CARGOWATCH_HTTP_SHUTDOWN_TIMEOUT" envDefault:"10s"`
}

type serverEnv struct {
	InitialAlertsEnabled  bool `env:"CARGOWATCH_ALERTS_ENABLED" envDefault:"false"`
	Alertmanager          alertmanagerEnv
	Database              databaseEnv
	Broker                brokerEnv
	GRPC                  grpcEnv
	OIDC                  oidcEnv
	HTTP                  httpEnv
	AuthEnabled           string           `env:"CARGOWATCH_AUTH_ENABLED" envDefault:"true"`
	OIDCAdminGroup        string           `env:"CARGOWATCH_OIDC_ADMIN_GROUP"`
	HTTPImportToken       envSecret        `env:"CARGOWATCH_HTTP_IMPORT_TOKEN"`
	EventReadTimeout      positiveDuration `env:"CARGOWATCH_EVENT_READ_TIMEOUT"`
	EventWriteTimeout     positiveDuration `env:"CARGOWATCH_EVENT_WRITE_TIMEOUT"`
	AlertStatusTimeout    positiveDuration `env:"CARGOWATCH_ALERT_STATUS_TIMEOUT"`
	RegistryTimeout       positiveDuration `env:"CARGOWATCH_REGISTRY_TIMEOUT"`
	IngestAcceptTimeout   positiveDuration `env:"CARGOWATCH_INGEST_ACCEPT_TIMEOUT"`
	DetectionTimeout      positiveDuration `env:"CARGOWATCH_DETECTION_BATCH_TIMEOUT"`
	DetectionRulesFile    string           `env:"CARGOWATCH_DETECTION_RULES_FILE"`
	AuditExecCommand      bool             `env:"CARGOWATCH_AUDIT_CAPTURE_EXEC_COMMAND" envDefault:"false"`
	ExecNetworkFlowLimit  int              `env:"CARGOWATCH_EXEC_NETWORK_FLOW_LIMIT" envDefault:"25"`
	ExecSequenceQuerySize int              `env:"CARGOWATCH_EXEC_SEQUENCE_QUERY_SIZE" envDefault:"64"`
	PodHistoryMaxWindow   positiveDuration `env:"CARGOWATCH_POD_HISTORY_MAX_WINDOW" envDefault:"24h"`
	IncidentMaxAlerts     int              `env:"CARGOWATCH_INCIDENT_MAX_ALERTS" envDefault:"50"`
	AlertStatusScanLimit  int              `env:"CARGOWATCH_ALERT_STATUS_SCAN_LIMIT" envDefault:"500"`
	IngestProgressTimeout positiveDuration `env:"CARGOWATCH_INGEST_PROGRESS_TIMEOUT" envDefault:"1s"`
	ReportStaleIntervals  *int32           `env:"CARGOWATCH_AGENT_REPORT_STALE_INTERVALS"`
	PodSecurityDBTimeout  positiveDuration `env:"CARGOWATCH_POD_SECURITY_DB_TIMEOUT" envDefault:"5s"`

	DetectionPreviewMaxWindow positiveDuration `env:"CARGOWATCH_DETECTION_PREVIEW_MAX_WINDOW" envDefault:"24h"`
	DetectionPreviewTimeout   positiveDuration `env:"CARGOWATCH_DETECTION_PREVIEW_TIMEOUT" envDefault:"5s"`
	DetectionPreviewMaxEvents int              `env:"CARGOWATCH_DETECTION_PREVIEW_MAX_EVENTS" envDefault:"5000"`
}

type grpcEnv struct {
	Address         string           `env:"CARGOWATCH_GRPC_ADDR,required,notEmpty"`
	TLSDirectory    string           `env:"CARGOWATCH_TLS_DIR,notEmpty" envDefault:"/etc/cargowatch/tls"`
	ReadyTimeout    positiveDuration `env:"CARGOWATCH_GRPC_READY_TIMEOUT" envDefault:"5s"`
	ShutdownTimeout positiveDuration `env:"CARGOWATCH_GRPC_SHUTDOWN_TIMEOUT" envDefault:"5s"`
}

func LoadServer() (Server, error) {
	// Report a missing broker choice before validating settings required to connect.
	brokerType, err := loadBrokerType()
	if err != nil {
		return Server{}, err
	}

	settings, err := readEnv[serverEnv]()
	if err != nil {
		return Server{}, err
	}
	return settings.config(brokerType)
}

func (settings serverEnv) config(brokerType BrokerType) (Server, error) {
	var oidcConfig *oidc.Config
	switch settings.AuthEnabled {
	case "true":
		options, err := settings.OIDC.config()
		if err != nil {
			return Server{}, err
		}
		group := settings.OIDCAdminGroup
		if group != "" && (strings.TrimSpace(group) != group || strings.ContainsFunc(group, unicode.IsControl)) {
			return Server{}, errors.New("CARGOWATCH_OIDC_ADMIN_GROUP must be a valid exact group name")
		}
		oidcConfig = &options
	case "false":
	default:
		return Server{}, errors.New("CARGOWATCH_AUTH_ENABLED must be true or false")
	}

	database, err := settings.Database.config()
	if err != nil {
		return Server{}, err
	}
	broker, err := settings.Broker.config(brokerType)
	if err != nil {
		return Server{}, err
	}
	if _, _, err := net.SplitHostPort(settings.GRPC.Address); err != nil {
		return Server{}, errors.New("CARGOWATCH_GRPC_ADDR must be a host:port address")
	}
	if settings.ExecNetworkFlowLimit < 1 || settings.ExecNetworkFlowLimit > flow.MaxPageSize {
		return Server{}, fmt.Errorf("CARGOWATCH_EXEC_NETWORK_FLOW_LIMIT must be between 1 and %d", flow.MaxPageSize)
	}

	importToken := settings.HTTPImportToken.Secret
	if !importToken.IsEmpty() && len(importToken.Reveal()) < minHTTPImportTokenBytes {
		return Server{}, fmt.Errorf("CARGOWATCH_HTTP_IMPORT_TOKEN must be at least %d bytes", minHTTPImportTokenBytes)
	}

	var staleIntervals int32
	if settings.ReportStaleIntervals != nil {
		staleIntervals = *settings.ReportStaleIntervals
		if staleIntervals < 1 {
			return Server{}, errors.New("CARGOWATCH_AGENT_REPORT_STALE_INTERVALS must be positive")
		}
	}

	if settings.IncidentMaxAlerts < 1 {
		return Server{}, errors.New("CARGOWATCH_INCIDENT_MAX_ALERTS must be positive")
	}
	if settings.AlertStatusScanLimit < 1 || settings.AlertStatusScanLimit == math.MaxInt {
		return Server{}, errors.New("invalid CARGOWATCH_ALERT_STATUS_SCAN_LIMIT")
	}

	if settings.ExecSequenceQuerySize < 1 {
		return Server{}, errors.New("CARGOWATCH_EXEC_SEQUENCE_QUERY_SIZE must be positive")
	}

	if settings.DetectionPreviewMaxEvents < 1 {
		return Server{}, errors.New("CARGOWATCH_DETECTION_PREVIEW_MAX_EVENTS must be positive")
	}

	alertmanager, err := settings.Alertmanager.config()
	if err != nil {
		return Server{}, err
	}

	var metricsBrokerTimeout time.Duration
	if settings.HTTP.MetricsEnabled {
		metricsBrokerTimeout, err = parseDurationEnv("CARGOWATCH_METRICS_BROKER_TIMEOUT", settings.HTTP.MetricsBrokerTimeout)
		if err != nil {
			return Server{}, err
		}
	}

	return Server{
		InitialAlertsEnabled: settings.InitialAlertsEnabled,
		Alertmanager:         alertmanager,
		Database:             database,
		Broker:               broker,
		GRPC: ingest.Config{
			Address:         settings.GRPC.Address,
			TLSDirectory:    settings.GRPC.TLSDirectory,
			ReadyTimeout:    time.Duration(settings.GRPC.ReadyTimeout),
			ShutdownTimeout: time.Duration(settings.GRPC.ShutdownTimeout),
		},
		OIDC:            oidcConfig,
		OIDCAdminGroup:  settings.OIDCAdminGroup,
		HTTPImportToken: importToken,
		EventStoreTimeouts: event.StoreTimeouts{
			Read:  cmp.Or(time.Duration(settings.EventReadTimeout), event.DefaultReadTimeout),
			Write: cmp.Or(time.Duration(settings.EventWriteTimeout), event.DefaultWriteTimeout),
		},
		AlertStatusTimeout:  cmp.Or(time.Duration(settings.AlertStatusTimeout), event.DefaultAlertStatusTimeout),
		RegistryTimeout:     cmp.Or(time.Duration(settings.RegistryTimeout), clusterservice.DefaultTimeout),
		IngestAcceptTimeout: cmp.Or(time.Duration(settings.IngestAcceptTimeout), ingestservice.DefaultAcceptTimeout),
		HTTP: HTTP{
			MetricsEnabled:       settings.HTTP.MetricsEnabled,
			MetricsBrokerTimeout: metricsBrokerTimeout,
			ReadyTimeout:         time.Duration(settings.HTTP.ReadyTimeout),
			ReadHeaderTimeout:    time.Duration(settings.HTTP.ReadHeaderTimeout),
			ReadTimeout:          time.Duration(settings.HTTP.ReadTimeout),
			WriteTimeout:         time.Duration(settings.HTTP.WriteTimeout),
			IdleTimeout:          time.Duration(settings.HTTP.IdleTimeout),
			ShutdownTimeout:      time.Duration(settings.HTTP.ShutdownTimeout),
		},
		DetectionTimeout:      time.Duration(settings.DetectionTimeout),
		DetectionRulesFile:    settings.DetectionRulesFile,
		AuditExecCommand:      settings.AuditExecCommand,
		ExecNetworkFlowLimit:  settings.ExecNetworkFlowLimit,
		ExecSequenceQuerySize: settings.ExecSequenceQuerySize,
		PodHistoryMaxWindow:   time.Duration(settings.PodHistoryMaxWindow),
		IncidentMaxAlerts:     settings.IncidentMaxAlerts,
		AlertStatusScanLimit:  settings.AlertStatusScanLimit,
		IngestProgressTimeout: time.Duration(settings.IngestProgressTimeout),
		ReportStaleIntervals:  staleIntervals,
		PodSecurityDBTimeout:  time.Duration(settings.PodSecurityDBTimeout),

		DetectionPreviewMaxWindow: time.Duration(settings.DetectionPreviewMaxWindow),
		DetectionPreviewTimeout:   time.Duration(settings.DetectionPreviewTimeout),
		DetectionPreviewMaxEvents: settings.DetectionPreviewMaxEvents,
	}, nil
}
