package account

import (
	"errors"
	"time"
	"uuid"
)

var ErrSessionNotFound = errors.New("account session not found")

const SessionLifetime = 12 * time.Hour

type Identity struct {
	Issuer        string
	Subject       string
	Email         string
	EmailVerified bool
	Name          string
	Groups        []string
}

type Profile struct {
	ID              uuid.UUID
	Email           string
	EmailVerified   bool
	Name            string
	Grants          []Grant
	RolePermissions map[Role][]Permission
	ConfiguredAdmin bool
}
