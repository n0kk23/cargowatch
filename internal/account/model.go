package account

import (
	"errors"
	"time"

	"github.com/google/uuid"
)

var ErrSessionNotFound = errors.New("account session not found")

const SessionLifetime = 12 * time.Hour

type Identity struct {
	Issuer        string
	Subject       string
	Email         string
	EmailVerified bool
	Name          string
}

type Profile struct {
	ID            uuid.UUID
	Email         string
	EmailVerified bool
	Name          string
}
