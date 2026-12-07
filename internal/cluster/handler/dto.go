package handler

type updateClusterRequest struct {
	IsEnabled *bool `json:"isEnabled"`
	Version   int64 `json:"version"`
}
