package apperrors

import (
	"encoding/json"
	"net/http"
)

type Response struct {
	Error ResponseError `json:"error"`
}

type ResponseError struct {
	Code    Code   `json:"code"`
	Message string `json:"message"`
}

func StatusCode(err error) int {
	switch CodeOf(err) {
	case CodeValidation:
		return http.StatusBadRequest
	case CodeUnauthorized:
		return http.StatusUnauthorized
	case CodeForbidden:
		return http.StatusForbidden
	case CodeNotFound:
		return http.StatusNotFound
	case CodeConflict:
		return http.StatusConflict
	case CodeUnavailable, CodeTransientDependency:
		return http.StatusServiceUnavailable
	default:
		return http.StatusInternalServerError
	}
}

func WriteHTTP(w http.ResponseWriter, err error) {
	status := StatusCode(err)
	resp := Response{
		Error: ResponseError{
			Code:    CodeOf(err),
			Message: MessageOf(err),
		},
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	_ = json.NewEncoder(w).Encode(resp)
}
