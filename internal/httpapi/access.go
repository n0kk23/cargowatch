package httpapi

import (
	"net/http"
	"net/url"

	"k8s.io/apimachinery/pkg/util/validation"

	"cargowatch/internal/account"
	accounthandler "cargowatch/internal/account/handler"
	"cargowatch/internal/httpx"
)

func requireEventScope(authorize bool, permission account.Permission) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			params, err := url.ParseQuery(r.URL.RawQuery)
			ids := params["cluster_id"]
			if err != nil || len(ids) != 1 {
				httpx.WriteError(w, http.StatusBadRequest, "one valid cluster_id is required")
				return
			}
			id, ok := httpx.ParseClusterID(ids[0])
			if !ok {
				httpx.WriteError(w, http.StatusBadRequest, "one valid cluster_id is required")
				return
			}
			scope := httpx.EventScope{ClusterID: id, Params: params}
			namespace := params.Get("namespace")
			if pathNamespace := r.PathValue("namespace"); pathNamespace != "" {
				if namespace != "" && namespace != pathNamespace {
					httpx.WriteError(w, http.StatusBadRequest, "namespace conflicts with path")
					return
				}
				namespace = pathNamespace
			}
			if len(params["namespace"]) > 1 || namespace != "" && len(validation.IsDNS1123Label(namespace)) != 0 {
				httpx.WriteError(w, http.StatusBadRequest, "invalid namespace")
				return
			}
			scope.Namespace = namespace
			if authorize {
				user := accounthandler.CurrentUser(r.Context())
				if !user.Can(permission, account.Scope{ClusterID: id}) {
					if !user.Can(permission, account.Scope{ClusterID: id, Namespace: namespace}) {
						httpx.WriteError(w, http.StatusForbidden, "cluster access denied")
						return
					}
					scope.NamespaceRestricted = true
				}
			}
			next.ServeHTTP(w, r.WithContext(httpx.WithEventScope(r.Context(), scope)))
		})
	}
}

func requireInstallationPermission(permission account.Permission) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !accounthandler.CurrentUser(r.Context()).Can(permission, account.Scope{}) {
				httpx.WriteError(w, http.StatusForbidden, "installation access denied")
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

func requireClusterUpdate(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id, ok := httpx.ParseClusterID(r.PathValue("cluster_id"))
		if !ok {
			httpx.WriteError(w, http.StatusBadRequest, "invalid cluster_id")
			return
		}
		if !accounthandler.CurrentUser(r.Context()).Can(account.UpdateClusters, account.Scope{ClusterID: id}) {
			httpx.WriteError(w, http.StatusForbidden, "cluster access denied")
			return
		}
		next.ServeHTTP(w, r)
	})
}
