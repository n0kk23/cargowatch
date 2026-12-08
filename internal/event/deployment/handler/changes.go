package handler

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"github.com/google/uuid"
	"k8s.io/apimachinery/pkg/util/validation"

	"cargowatch/internal/event"
	"cargowatch/internal/event/deployment"
	"cargowatch/internal/httpx"
)

type Service interface {
	Ingest(context.Context, event.Cluster, deployment.Transition) error
	List(context.Context, deployment.Query) (event.Page[deployment.Event, deployment.Key], error)
}

func Ingest(svc Service, cluster event.Cluster) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, httpx.MaxWebhookBytes))
		decoder.DisallowUnknownFields()

		var input changeRequest
		err := decoder.Decode(&input)
		if err == nil {
			var trailing json.RawMessage
			if err = decoder.Decode(&trailing); err == io.EOF {
				err = nil
			} else if err == nil {
				err = event.ErrInvalidPayload
			}
		}
		if err != nil {
			if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
				httpx.WriteError(w, http.StatusRequestEntityTooLarge, "deployment change is too large")
				return
			}
			httpx.WriteError(w, http.StatusBadRequest, "invalid deployment change")
			return
		}

		switch err := svc.Ingest(r.Context(), cluster, deployment.Transition(input)); {
		case err == nil:
			w.WriteHeader(http.StatusNoContent)
		case errors.Is(err, event.ErrInvalidPayload):
			httpx.WriteError(w, http.StatusBadRequest, "invalid deployment change")
		default:
			httpx.WriteError(w, http.StatusServiceUnavailable, "event store unavailable")
		}
	}
}

func List(svc Service) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		params := r.URL.Query()
		clusterID, err := uuid.Parse(params.Get("cluster_id"))
		namespace, name := params.Get("namespace"), params.Get("deployment")
		if err != nil || len(validation.IsDNS1123Label(namespace)) != 0 || len(validation.IsDNS1123Subdomain(name)) != 0 {
			httpx.WriteError(w, http.StatusBadRequest, "valid cluster_id, namespace, and deployment are required")
			return
		}

		limit, err := httpx.ParsePageLimit(params.Get("limit"))
		if err != nil {
			httpx.WriteError(w, http.StatusBadRequest, err.Error())
			return
		}
		after, err := httpx.DecodeCursor[deployment.Key](params.Get("cursor"))
		if err != nil || (after != nil && (after.DeploymentUID == "" ||
			after.PreviousGeneration <= 0 || after.Generation <= after.PreviousGeneration)) {
			httpx.WriteError(w, http.StatusBadRequest, "invalid cursor")
			return
		}

		page, err := svc.List(r.Context(), deployment.Query{
			ClusterID:  clusterID.String(),
			Namespace:  namespace,
			Deployment: name,
			After:      after,
			Limit:      limit,
		})
		if err != nil {
			httpx.WriteError(w, http.StatusServiceUnavailable, "event store unavailable")
			return
		}
		httpx.WriteEventPage(w, page)
	}
}
