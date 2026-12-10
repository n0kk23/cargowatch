package deployment

type Key struct {
	CreatedUS          int64  `json:"createdAtMicros"`
	DeploymentUID      string `json:"deploymentUid"`
	Generation         int64  `json:"generation"`
	PreviousGeneration int64  `json:"previousGeneration"`
}

func (e Event) CursorKey() Key {
	return Key{
		CreatedUS:          e.CreatedAt.UnixMicro(),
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
