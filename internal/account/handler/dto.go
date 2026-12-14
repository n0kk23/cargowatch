package handler

import (
	"uuid"

	"cargowatch/internal/account"
)

type profileResponse struct {
	AuthEnabled   bool            `json:"authEnabled"`
	ID            uuid.UUID       `json:"id"`
	Email         string          `json:"email"`
	EmailVerified bool            `json:"emailVerified"`
	Name          string          `json:"name"`
	Grants        []account.Grant `json:"grants"`
}

type rolePermissionsRequest struct {
	Permissions []account.Permission `json:"permissions"`
}

type rolePermissionsResponse struct {
	Role        account.Role         `json:"role"`
	Permissions []account.Permission `json:"permissions"`
}

type roleBindingRequest struct {
	Group     string       `json:"group"`
	Role      account.Role `json:"role"`
	ClusterID string       `json:"clusterId"`
	Namespace string       `json:"namespace"`
}

type roleBindingResponse struct {
	Group     string       `json:"group"`
	Role      account.Role `json:"role"`
	ClusterID *uuid.UUID   `json:"clusterId"`
	Namespace string       `json:"namespace,omitempty"`
}

func currentProfileResponse(profile account.Profile) profileResponse {
	return profileResponse{
		AuthEnabled:   true,
		ID:            profile.ID,
		Email:         profile.Email,
		EmailVerified: profile.EmailVerified,
		Name:          profile.Name,
		Grants:        append([]account.Grant{}, profile.Grants...),
	}
}
