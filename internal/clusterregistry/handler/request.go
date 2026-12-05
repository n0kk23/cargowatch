package handler

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"github.com/google/uuid"

	"cargowatch/internal/httpx"
)

const maxRequestBytes = 1_024 // 1 KiB

func decodeRequest(w http.ResponseWriter, r *http.Request, dst any, invalidMessage string) bool {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxRequestBytes))
	decoder.DisallowUnknownFields()
	err := decoder.Decode(dst)
	if err == nil {
		err = decoder.Decode(new(json.RawMessage))
		if err == io.EOF {
			return true
		}
	}

	if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
		httpx.WriteError(w, http.StatusRequestEntityTooLarge, "request body is too large")
	} else {
		httpx.WriteError(w, http.StatusBadRequest, invalidMessage)
	}
	return false
}

func pathID(w http.ResponseWriter, r *http.Request, name string) (uuid.UUID, bool) {
	raw := r.PathValue(name)
	id, err := uuid.Parse(raw)
	if err != nil || id == uuid.Nil || id.String() != raw {
		httpx.WriteError(w, http.StatusBadRequest, "invalid "+name)
		return uuid.Nil, false
	}
	return id, true
}
