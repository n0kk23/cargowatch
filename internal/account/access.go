package account

import (
	"errors"
	"strings"
	"uuid"
)

type Role string

const (
	InstallationAdmin Role = "admin"
	ClusterOperator   Role = "operator"
	ClusterReader     Role = "reader"
)

type Grant struct {
	Role      Role       `json:"role"`
	ClusterID *uuid.UUID `json:"clusterId"`
}

type RoleBinding struct {
	Group string `json:"group"`
	Grant
}

func (b RoleBinding) Validate() error {
	if strings.TrimSpace(b.Group) == "" || strings.ContainsRune(b.Group, '\x00') {
		return errors.New("OIDC group is required and must be valid text")
	}
	switch b.Role {
	case InstallationAdmin:
		if b.ClusterID != nil {
			return errors.New("admin applies to the whole installation")
		}
	case ClusterOperator, ClusterReader:
		if b.ClusterID == nil || *b.ClusterID == uuid.Nil() {
			return errors.New("operator and reader require a cluster UUID")
		}
	default:
		return errors.New("role must be admin, operator, or reader")
	}
	return nil
}

func (p Profile) IsInstallationAdmin() bool {
	for _, grant := range p.Grants {
		if grant.Role == InstallationAdmin && grant.ClusterID == nil {
			return true
		}
	}
	return false
}

func (p Profile) CanReadCluster(id uuid.UUID) bool {
	return p.CanManageCluster(id) || p.hasClusterRole(id, ClusterReader)
}

func (p Profile) CanManageCluster(id uuid.UUID) bool {
	return p.IsInstallationAdmin() || p.hasClusterRole(id, ClusterOperator)
}

func (p Profile) hasClusterRole(id uuid.UUID, role Role) bool {
	for _, grant := range p.Grants {
		if grant.Role == role && grant.ClusterID != nil && *grant.ClusterID == id {
			return true
		}
	}
	return false
}
