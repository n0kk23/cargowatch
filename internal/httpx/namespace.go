package httpx

import "context"

type namespaceScope struct{}

func WithNamespaceScope(ctx context.Context) context.Context {
	return context.WithValue(ctx, namespaceScope{}, true)
}

func IsNamespaceScoped(ctx context.Context) bool {
	scoped, _ := ctx.Value(namespaceScope{}).(bool)
	return scoped
}
