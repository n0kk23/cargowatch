package alert

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"time"
	"uuid"

	"cargowatch/internal/detection"
)

type Status string

const (
	Open         Status = "open"
	Acknowledged Status = "acknowledged"
	Resolved     Status = "resolved"
)

func (s Status) Valid() bool {
	return s == Open || s == Acknowledged || s == Resolved
}

var (
	ErrAlertNotFound     = errors.New("alert not found")
	ErrStatusConflict    = errors.New("invalid alert status transition")
	ErrStatusUnavailable = errors.New("alert status store unavailable")
)

type State struct {
	Status          Status     `json:"status"`
	StatusChangedAt *time.Time `json:"statusChangedAt,omitempty"`
	StatusChangedBy *uuid.UUID `json:"statusChangedBy,omitempty"`
}

// ID carries the exact ClickHouse key for lookups. PostgreSQL indexes its digest
// so large source keys do not exceed the PostgreSQL index entry size.
type ID string

func (k Key) ID() ID {
	encode := base64.RawURLEncoding.EncodeToString
	return ID(strings.Join([]string{
		strconv.FormatInt(k.OccurredUS, 10),
		encode([]byte(k.Source)),
		encode([]byte(k.RuleID)),
		encode([]byte(k.EventKey)),
	}, "."))
}

func (id ID) Key() (Key, error) {
	parts := strings.SplitN(string(id), ".", 4)
	if len(parts) == 4 {
		us, timeErr := strconv.ParseInt(parts[0], 10, 64)
		source, sourceErr := base64.RawURLEncoding.DecodeString(parts[1])
		rule, ruleErr := base64.RawURLEncoding.DecodeString(parts[2])
		eventKey, eventErr := base64.RawURLEncoding.DecodeString(parts[3])
		if timeErr == nil && sourceErr == nil && ruleErr == nil && eventErr == nil &&
			len(source) > 0 && len(rule) > 0 && len(eventKey) > 0 {
			key := Key{
				OccurredUS: us,
				Source:     detection.Source(source),
				RuleID:     string(rule),
				EventKey:   string(eventKey),
			}
			if key.ID() == id {
				return key, nil
			}
		}
	}
	return Key{}, errors.New("invalid alert ID")
}

func (id ID) Digest() string {
	digest := sha256.Sum256([]byte(id))
	return hex.EncodeToString(digest[:])
}
