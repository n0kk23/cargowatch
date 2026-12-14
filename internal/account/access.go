package account

import (
	"errors"
	"strings"
	"uuid"

	"k8s.io/apimachinery/pkg/util/validation"
)

type Role string

var ErrInvalidRoleBinding = errors.New("invalid role binding")

const (
	InstallationAdmin Role = "admin"
	ClusterOperator   Role = "operator"
	ClusterReader     Role = "reader"
)

type Grant struct {
	Role      Role       `json:"role"`
	ClusterID *uuid.UUID `json:"clusterId"`
	Namespace string     `json:"namespace,omitempty"`
}

type RoleBinding struct {
	Group string `json:"group"`
	Grant
}

func (b RoleBinding) Validate() error {
	if strings.TrimSpace(b.Group) == "" || strings.ContainsRune(b.Group, '\x00') {
		return errors.New("OIDC group is required and must be valid text")
	}
	if b.Namespace != "" && (b.Role != ClusterReader || len(validation.IsDNS1123Label(b.Namespace)) != 0) {
		return errors.New("namespace must be a valid Kubernetes namespace and requires the reader role")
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
		if grant.Role == InstallationAdmin && grant.ClusterID == nil && grant.Namespace == "" {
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

func (p Profile) CanReadNamespace(id uuid.UUID, namespace string) bool {
	if namespace == "" {
		return false
	}
	for _, grant := range p.Grants {
		if grant.Role == ClusterReader && grant.ClusterID != nil && *grant.ClusterID == id && grant.Namespace == namespace {
			return true
		}
	}
	return p.CanReadCluster(id)
}

func (p Profile) hasClusterRole(id uuid.UUID, role Role) bool {
	for _, grant := range p.Grants {
		if grant.Role == role && grant.ClusterID != nil && *grant.ClusterID == id && grant.Namespace == "" {
			return true
		}
	}
	return false
}
