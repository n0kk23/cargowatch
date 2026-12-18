package config

import (
	"errors"
	"net/url"
	"slices"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/util/validation"

	"cargowatch/internal/event/alert/alertmanager"
)

type Alertmanager struct {
	Client       alertmanager.Config
	Channels     []string
	PollInterval time.Duration
	BatchSize    uint64
}

type alertmanagerEnv struct {
	Channels     []string         `env:"CARGOWATCH_ALERTMANAGER_CHANNELS"`
	URL          envSecret        `env:"CARGOWATCH_ALERTMANAGER_URL"`
	BearerToken  envSecret        `env:"CARGOWATCH_ALERTMANAGER_BEARER_TOKEN"`
	Username     envSecret        `env:"CARGOWATCH_ALERTMANAGER_USERNAME"`
	Password     envSecret        `env:"CARGOWATCH_ALERTMANAGER_PASSWORD"`
	Timeout      positiveDuration `env:"CARGOWATCH_ALERTMANAGER_TIMEOUT" envDefault:"5s"`
	ActiveFor    positiveDuration `env:"CARGOWATCH_ALERTMANAGER_ACTIVE_FOR" envDefault:"5m"`
	PollInterval positiveDuration `env:"CARGOWATCH_ALERTMANAGER_POLL_INTERVAL" envDefault:"10s"`
	BatchSize    uint64           `env:"CARGOWATCH_ALERTMANAGER_BATCH_SIZE" envDefault:"100"`
}

func (settings alertmanagerEnv) config() (*Alertmanager, error) {
	if settings.URL.IsEmpty() {
		return nil, nil
	}

	endpoint, err := url.Parse(settings.URL.Reveal())
	if err != nil || endpoint.Hostname() == "" || endpoint.User != nil ||
		endpoint.RawQuery != "" || endpoint.ForceQuery || endpoint.Fragment != "" ||
		(endpoint.Scheme != "https" && endpoint.Scheme != "http") {
		return nil, errors.New("CARGOWATCH_ALERTMANAGER_URL must be an HTTP(S) base URL without credentials, query or fragment")
	}
	hasBearer := !settings.BearerToken.IsEmpty()
	hasBasic := !settings.Username.IsEmpty()
	hasPassword := !settings.Password.IsEmpty()
	if hasBasic != hasPassword || (hasBearer && hasBasic) {
		return nil, errors.New("configure either an Alertmanager bearer token or both username and password")
	}
	if (hasBearer || hasBasic) && endpoint.Scheme != "https" {
		return nil, errors.New("HTTPS is required for Alertmanager credentials")
	}
	if hasBearer && strings.ContainsAny(settings.BearerToken.Reveal(), " \t\r\n") {
		return nil, errors.New("invalid CARGOWATCH_ALERTMANAGER_BEARER_TOKEN")
	}
	if hasBasic && strings.Contains(settings.Username.Reveal(), ":") {
		return nil, errors.New("invalid CARGOWATCH_ALERTMANAGER_USERNAME")
	}
	if settings.BatchSize == 0 {
		return nil, errors.New("CARGOWATCH_ALERTMANAGER_BATCH_SIZE must be positive")
	}
	if settings.ActiveFor <= settings.Timeout {
		return nil, errors.New("CARGOWATCH_ALERTMANAGER_ACTIVE_FOR must exceed CARGOWATCH_ALERTMANAGER_TIMEOUT")
	}

	for i, channel := range settings.Channels {
		if len(validation.IsDNS1123Label(channel)) != 0 || slices.Contains(settings.Channels[:i], channel) {
			return nil, errors.New("CARGOWATCH_ALERTMANAGER_CHANNELS must contain unique DNS labels")
		}
	}

	return &Alertmanager{
		Client: alertmanager.Config{
			URL:         *endpoint,
			BearerToken: settings.BearerToken.Secret,
			Username:    settings.Username.Secret,
			Password:    settings.Password.Secret,
			Timeout:     time.Duration(settings.Timeout),
			ActiveFor:   time.Duration(settings.ActiveFor),
		},
		Channels:     settings.Channels,
		PollInterval: time.Duration(settings.PollInterval),
		BatchSize:    settings.BatchSize,
	}, nil
}
