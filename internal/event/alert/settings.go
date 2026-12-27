package alert

import (
	"errors"
	"time"
	"uuid"

	"cargowatch/internal/detection"
)

var (
	ErrUnknownRule    = errors.New("unknown detection rule")
	ErrFixedRule      = errors.New("detection rule is managed by deployment")
	ErrUnknownChannel = errors.New("unknown alert channel")
)

type RuleSetting struct {
	ID           string
	Name         string
	Source       detection.Source
	Enabled      bool
	Configurable bool
}

type Route struct {
	ID      uuid.UUID
	RuleID  string
	Channel string
	From    time.Time
}
