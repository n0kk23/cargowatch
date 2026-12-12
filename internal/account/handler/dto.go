package handler

import (
	"uuid"

	"cargowatch/internal/account"
)

type profileResponse struct {
	ID            uuid.UUID `json:"id"`
	Email         string    `json:"email"`
	EmailVerified bool      `json:"emailVerified"`
	Name          string    `json:"name"`
}

func currentProfileResponse(profile account.Profile) profileResponse {
	return profileResponse{
		ID:            profile.ID,
		Email:         profile.Email,
		EmailVerified: profile.EmailVerified,
		Name:          profile.Name,
	}
}
