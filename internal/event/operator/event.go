package operator

import (
	"time"

	"cargowatch/internal/account"
)

type Action string

const (
	GrantRole          Action = "role.grant"
	RevokeRole         Action = "role.revoke"
	ReplacePermissions Action = "role.permissions"
	EnableRule         Action = "rule.enable"
	DisableRule        Action = "rule.disable"
	CreateRoute        Action = "route.create"
	DeleteRoute        Action = "route.delete"
)

func (a Action) Valid() bool {
	switch a {
	case GrantRole, RevokeRole, ReplacePermissions, EnableRule, DisableRule, CreateRoute, DeleteRoute:
		return true
	}
	return false
}

type Event struct {
	Version     uint64               `json:"version,string"`
	ChangedAt   time.Time            `json:"changedAt"`
	ActorID     string               `json:"actorId,omitempty"`
	Action      Action               `json:"action"`
	ClusterID   string               `json:"clusterId,omitempty"`
	Namespace   string               `json:"namespace,omitempty"`
	Group       string               `json:"group,omitempty"`
	Role        account.Role         `json:"role,omitempty"`
	Permissions []account.Permission `json:"permissions,omitzero"`
	RuleID      string               `json:"ruleId,omitempty"`
	RouteID     string               `json:"routeId,omitempty"`
	Channel     string               `json:"channel,omitempty"`
}

type Key struct {
	ChangedUS int64  `json:"changedAtMicros"`
	Version   uint64 `json:"version"`
}

func (e Event) CursorKey() Key {
	return Key{ChangedUS: e.ChangedAt.UnixMicro(), Version: e.Version}
}

type Query struct {
	ClusterID string
	Namespace string
	ActorID   string
	Action    Action
	FromUS    int64
	ThroughUS int64
	After     *Key
	Limit     int
}
