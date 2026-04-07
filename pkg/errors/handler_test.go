package apperrors

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestStatusCode(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want int
	}{
		{name: "validation", err: Validation("bad request"), want: http.StatusBadRequest},
		{name: "unauthorized", err: Unauthorized("nope"), want: http.StatusUnauthorized},
		{name: "forbidden", err: Forbidden("forbidden"), want: http.StatusForbidden},
		{name: "not_found", err: NotFound("missing"), want: http.StatusNotFound},
		{name: "conflict", err: Conflict("conflict"), want: http.StatusConflict},
		{name: "unavailable", err: Unavailable("downstream"), want: http.StatusServiceUnavailable},
		{name: "internal", err: Internal("boom"), want: http.StatusInternalServerError},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := StatusCode(tt.err); got != tt.want {
				t.Fatalf("StatusCode() = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestWriteHTTP(t *testing.T) {
	recorder := httptest.NewRecorder()

	WriteHTTP(recorder, Validation("invalid payload"))

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusBadRequest)
	}

	var response Response
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}

	if response.Error.Code != CodeValidation {
		t.Fatalf("error code = %s, want %s", response.Error.Code, CodeValidation)
	}
	if response.Error.Message != "invalid payload" {
		t.Fatalf("error message = %q, want %q", response.Error.Message, "invalid payload")
	}
}
