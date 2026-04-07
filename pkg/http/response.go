package httpx

import (
	"bytes"
	"encoding/json"
	"io"
	"mime"
	"net/http"
	"strings"

	apperrors "bnpl/pkg/errors"
)

const DefaultJSONBodyLimit int64 = 1 << 20

type DataResponse struct {
	Data any `json:"data"`
}

func WriteJSON(w http.ResponseWriter, status int, payload any) error {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	return json.NewEncoder(w).Encode(payload)
}

func WriteData(w http.ResponseWriter, status int, data any) error {
	return WriteJSON(w, status, DataResponse{Data: data})
}

func WriteNoContent(w http.ResponseWriter) {
	w.WriteHeader(http.StatusNoContent)
}

func WriteError(w http.ResponseWriter, err error) {
	apperrors.WriteHTTP(w, err)
}

func DecodeJSON(r *http.Request, dst any, maxBytes int64) error {
	if maxBytes <= 0 {
		maxBytes = DefaultJSONBodyLimit
	}

	if err := validateJSONContentType(r); err != nil {
		return err
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, maxBytes+1))
	if err != nil {
		return apperrors.Wrap(err, apperrors.CodeInternal, "failed to read request body")
	}
	if int64(len(body)) > maxBytes {
		return apperrors.Validation("request body exceeds limit")
	}
	if len(body) == 0 {
		return apperrors.Validation("request body is required")
	}

	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()

	if err := decoder.Decode(dst); err != nil {
		switch {
		case strings.Contains(err.Error(), "http: request body too large"):
			return apperrors.Validation("request body exceeds limit")
		default:
			return apperrors.Validation("invalid JSON body")
		}
	}

	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return apperrors.Validation("request body must contain a single JSON object")
	}

	return nil
}

func validateJSONContentType(r *http.Request) error {
	contentType := strings.TrimSpace(r.Header.Get("Content-Type"))
	if contentType == "" {
		return nil
	}

	mediaType, _, err := mime.ParseMediaType(contentType)
	if err != nil {
		return apperrors.Validation("invalid Content-Type header")
	}
	if mediaType != "application/json" {
		return apperrors.Validation("Content-Type must be application/json")
	}

	return nil
}
