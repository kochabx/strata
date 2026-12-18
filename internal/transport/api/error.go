package api

import (
	"context"
	"errors"
	"net/http"

	"github.com/kochabx/kit/fault"
	kithttp "github.com/kochabx/kit/x/transport/http"
	"github.com/kochabx/strata/internal/strata"
)

// Preserve the Strata HTTP response schema for existing clients.
type responseEnvelope[T any] struct {
	Code int    `json:"code"`
	Msg  string `json:"msg"`
	Data T      `json:"data,omitzero"`
}

func writeOK[T any](w http.ResponseWriter, data T) {
	kithttp.JSON(w, http.StatusOK, responseEnvelope[T]{Code: http.StatusOK, Msg: "ok", Data: data})
}

func writeFault(w http.ResponseWriter, problem *fault.Error) {
	status := problem.HTTPStatus()
	kithttp.JSON(w, status, responseEnvelope[any]{Code: status, Msg: problem.Message()})
}

func writeError(w http.ResponseWriter, err error) {
	var problem *fault.Error
	switch {
	case errors.Is(err, strata.ErrNotFound):
		problem = fault.NotFound("resource not found")
	case errors.Is(err, strata.ErrAlreadyExists):
		problem = fault.Conflict("resource already exists")
	case errors.Is(err, strata.ErrInvalidInput):
		problem = fault.BadRequest("invalid input")
	case errors.Is(err, strata.ErrForbidden):
		problem = fault.Forbidden(err.Error())
	case errors.Is(err, context.Canceled):
		problem = fault.Canceled("request canceled").WithStatus(http.StatusRequestTimeout)
	case errors.Is(err, context.DeadlineExceeded):
		problem = fault.DeadlineExceeded("operation timeout")
	default:
		problem = fault.Internal("internal server error")
	}
	writeFault(w, problem.WithCause(err))
}

// writeDetailed reports caller errors with their message, so search and read
// clients learn what to fix; other errors stay generic.
func writeDetailed(w http.ResponseWriter, err error) {
	if errors.Is(err, strata.ErrInvalidInput) {
		writeFault(w, fault.BadRequest(err.Error()).WithCause(err))
		return
	}
	writeError(w, err)
}
