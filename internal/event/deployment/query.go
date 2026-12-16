package deployment

import "time"

type Key struct {
	CreatedAt          time.Time `json:"createdAt"`
	DeploymentUID      string    `json:"deploymentUid"`
	Generation         int64     `json:"generation"`
	PreviousGeneration int64     `json:"previousGeneration"`
}

func (e Event) CursorKey() Key {
	return Key{
		CreatedAt:          e.CreatedAt.UTC(),
		DeploymentUID:      e.DeploymentUID,
		Generation:         e.Generation,
		PreviousGeneration: e.PreviousGeneration,
	}
}

type Query struct {
	ClusterID  string
	Namespace  string
	Deployment string
	After      *Key
	Limit      int
}
