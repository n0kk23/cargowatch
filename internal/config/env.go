package config

import (
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/caarlos0/env/v11"
	"github.com/joho/godotenv"

	"cargowatch/internal/secret"
)

// LoadDotEnv supplies local defaults while preserving values set by the process environment.
func LoadDotEnv() error {
	if err := godotenv.Load(); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("load .env: %w", secret.RedactError(err))
	}
	return nil
}

// Keep environment decoding separate from Secret's explicit construction API.
type envSecret struct {
	secret.Secret
}

func (s *envSecret) UnmarshalText(value []byte) error {
	s.Secret = secret.New(string(value))
	return nil
}

func readEnv[T any]() (T, error) {
	return parseEnv[T](env.Options{})
}

func parseDurationEnv(name, raw string) (time.Duration, error) {
	var duration positiveDuration
	if err := duration.UnmarshalText([]byte(raw)); err != nil {
		return 0, fmt.Errorf("invalid environment value for %s: %w", name, err)
	}
	return time.Duration(duration), nil
}

func parseEnv[T any](options env.Options) (T, error) {
	config, err := env.ParseAsWithOptions[T](options)
	if err == nil {
		return config, nil
	}

	var zero T
	// Parser errors can contain raw environment values.
	if invalid, ok := errors.AsType[env.ParseError](err); ok {
		return zero, fmt.Errorf("invalid environment value for %s", invalid.Name)
	}
	if missing, ok := errors.AsType[env.VarIsNotSetError](err); ok {
		return zero, fmt.Errorf("%s is required", missing.Key)
	}
	if empty, ok := errors.AsType[env.EmptyVarError](err); ok {
		return zero, fmt.Errorf("%s is required", empty.Key)
	}
	return zero, errors.New("could not load environment configuration")
}
