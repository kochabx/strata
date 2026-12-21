package api

import (
	"context"
	"errors"
	"net/http"

	"github.com/kochabx/kit/fault"
	kithttp "github.com/kochabx/kit/x/transport/http"
	"github.com/kochabx/strata/internal/strata"
)

func writeOK[T any](w http.ResponseWriter, data T) {
	kithttp.OK(w, data)
}

func writeFault(w http.ResponseWriter, r *http.Request, problem *fault.Error) {
	kithttp.Fail(w, r, problem)
}

func writeError(w http.ResponseWriter, r *http.Request, err error) {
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
	writeFault(w, r, problem.WithCause(err))
}

// writeDetailed reports caller errors with their message, so search and read
// clients learn what to fix; other errors stay generic.
func writeDetailed(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(err, strata.ErrInvalidInput) {
		writeFault(w, r, fault.BadRequest(err.Error()).WithCause(err))
		return
	}
	writeError(w, r, err)
}
