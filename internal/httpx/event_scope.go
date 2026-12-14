package httpx

import (
	"context"
	"net/url"
	"uuid"
)

type EventScope struct {
	ClusterID           uuid.UUID
	Namespace           string
	NamespaceRestricted bool
	Params              url.Values
}

type eventScopeKey struct{}

func WithEventScope(ctx context.Context, scope EventScope) context.Context {
	return context.WithValue(ctx, eventScopeKey{}, scope)
}

func EventScopeFrom(ctx context.Context) EventScope {
	scope, _ := ctx.Value(eventScopeKey{}).(EventScope)
	return scope
}

func ParseClusterID(raw string) (uuid.UUID, bool) {
	id, err := uuid.Parse(raw)
	return id, err == nil && id != uuid.Nil() && id.String() == raw
}
