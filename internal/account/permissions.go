package account

import (
	"errors"
	"slices"
	"uuid"
)

type Permission string

const (
	ReadEvents           Permission = "events.read"
	UpdateAlerts         Permission = "alerts.updateStatus"
	ManageIncidents      Permission = "incidents.manage"
	ManageAlerts         Permission = "alerts.manageSettings"
	ManageDetectionRules Permission = "alerts.manageRules"
	ReadClusters         Permission = "clusters.read"
	CreateClusters       Permission = "clusters.create"
	UpdateClusters       Permission = "clusters.update"
	DeleteClusters       Permission = "clusters.delete"
	RegisterAgents       Permission = "agents.register"
	ManageAccess         Permission = "access.manage"
)

type Scope struct {
	ClusterID uuid.UUID
	Namespace string
}

type RolePermissions struct {
	Role        Role
	Permissions []Permission
}

var ErrInvalidRolePermissions = errors.New("invalid role permissions")

func DefaultRolePermissions(role Role) []Permission {
	switch role {
	case InstallationAdmin:
		return []Permission{ReadEvents, UpdateAlerts, ManageAlerts, ManageDetectionRules, ManageIncidents, ReadClusters, CreateClusters, UpdateClusters, DeleteClusters, RegisterAgents, ManageAccess}
	case ClusterOperator:
		return []Permission{ReadEvents, UpdateAlerts, ManageAlerts, ManageIncidents, ReadClusters, UpdateClusters}
	case ClusterReader:
		return []Permission{ReadEvents, ReadClusters}
	default:
		return nil
	}
}

func (policy RolePermissions) Validate() error {
	available := DefaultRolePermissions(InstallationAdmin)
	if DefaultRolePermissions(policy.Role) == nil || policy.Permissions == nil || len(policy.Permissions) > len(available) {
		return ErrInvalidRolePermissions
	}
	for i, permission := range policy.Permissions {
		if !slices.Contains(available, permission) || slices.Contains(policy.Permissions[:i], permission) {
			return ErrInvalidRolePermissions
		}
		switch permission {
		case CreateClusters, DeleteClusters, RegisterAgents, ManageAccess:
			if policy.Role != InstallationAdmin {
				return ErrInvalidRolePermissions
			}
		}
	}
	// Keep role administration reachable in installations bootstrapped by a stored binding.
	if policy.Role == InstallationAdmin && !slices.Contains(policy.Permissions, ManageAccess) {
		return ErrInvalidRolePermissions
	}
	return nil
}

func (p Profile) Can(permission Permission, scope Scope) bool {
	switch permission {
	case CreateClusters, DeleteClusters, RegisterAgents, ManageAccess:
		if scope.ClusterID != uuid.Nil() || scope.Namespace != "" {
			return false
		}
	case ReadClusters, UpdateClusters, ManageDetectionRules:
		if scope.ClusterID == uuid.Nil() || scope.Namespace != "" {
			return false
		}
	case ReadEvents, UpdateAlerts, ManageAlerts, ManageIncidents:
		if scope.ClusterID == uuid.Nil() {
			return false
		}
	default:
		return false
	}

	if p.ConfiguredAdmin {
		return true
	}
	for _, grant := range p.Grants {
		if grant.ClusterID == nil {
			if grant.Role != InstallationAdmin || grant.Namespace != "" {
				continue
			}
		} else if grant.Role == InstallationAdmin || *grant.ClusterID != scope.ClusterID ||
			grant.Namespace != "" && grant.Namespace != scope.Namespace {
			continue
		}

		permissions, overridden := p.RolePermissions[grant.Role]
		if !overridden {
			permissions = DefaultRolePermissions(grant.Role)
		}
		if slices.Contains(permissions, permission) {
			return true
		}
	}
	return false
}
