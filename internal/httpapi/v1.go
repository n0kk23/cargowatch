package httpapi

import (
	"net/http"

	"github.com/go-chi/chi/v5"

	"cargowatch/internal/account"
	accounthandler "cargowatch/internal/account/handler"
	operatorhandler "cargowatch/internal/event/operator/handler"
	"cargowatch/internal/httpx"
)

func registerV1(router chi.Router, config Config) {
	read := router
	if config.Accounts != nil {
		router.With(config.Accounts.RequireUser).Get("/me", config.Accounts.Me)
		read = read.With(config.Accounts.RequireUser)
		admin := read.With(requireInstallationPermission(account.ManageAccess), http.NewCrossOriginProtection().Handler)
		if config.RoleBindings != nil {
			admin.Get("/role-bindings", accounthandler.ListRoleBindings(config.RoleBindings))
			admin.Post("/role-bindings", accounthandler.GrantRoleBinding(config.RoleBindings))
			admin.Delete("/role-bindings", accounthandler.RevokeRoleBinding(config.RoleBindings))
		}
		if config.RolePermissions != nil {
			admin.Get("/roles", accounthandler.ListRolePermissions(config.RolePermissions))
			admin.Put("/roles/{role}/permissions", accounthandler.ReplaceRolePermissions(config.RolePermissions))
		}
	} else {
		router.Get("/me", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Cache-Control", "no-store")
			httpx.WriteJSON(w, http.StatusOK, map[string]bool{"authEnabled": false})
		})
	}

	if config.OperatorActions != nil {
		history := read
		if config.Accounts != nil {
			history = read.With(requireInstallationPermission(account.ManageAccess))
		}
		history.Get("/operator-actions", operatorhandler.List(config.OperatorActions))
	}
	registerEventRoutes(read, config)
	registerClusterRoutes(read, config)
	if !config.HTTPImportToken.IsEmpty() {
		registerIngestRoutes(router, config)
	}
}
