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
