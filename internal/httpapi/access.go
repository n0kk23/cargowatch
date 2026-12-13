package httpapi

import (
	"net/http"
	"net/url"
	"uuid"

	accounthandler "cargowatch/internal/account/handler"
	"cargowatch/internal/httpx"
)

func requireClusterRead(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		params, err := url.ParseQuery(r.URL.RawQuery)
		ids := params["cluster_id"]
		if err != nil || len(ids) != 1 {
			httpx.WriteError(w, http.StatusBadRequest, "one valid cluster_id is required")
			return
		}
		id, err := uuid.Parse(ids[0])
		if err != nil || id == uuid.Nil() || id.String() != ids[0] {
			httpx.WriteError(w, http.StatusBadRequest, "one valid cluster_id is required")
			return
		}
		if !accounthandler.CurrentUser(r.Context()).CanReadCluster(id) {
			httpx.WriteError(w, http.StatusForbidden, "cluster access denied")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func requireInstallationAdmin(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !accounthandler.CurrentUser(r.Context()).IsInstallationAdmin() {
			httpx.WriteError(w, http.StatusForbidden, "installation admin required")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func requireClusterManage(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rawID := r.PathValue("cluster_id")
		id, err := uuid.Parse(rawID)
		if err != nil || id == uuid.Nil() || id.String() != rawID {
			httpx.WriteError(w, http.StatusBadRequest, "invalid cluster_id")
			return
		}
		if !accounthandler.CurrentUser(r.Context()).CanManageCluster(id) {
			httpx.WriteError(w, http.StatusForbidden, "cluster access denied")
			return
		}
		next.ServeHTTP(w, r)
	})
}
