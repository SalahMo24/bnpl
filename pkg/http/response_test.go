package httpx

import (
	"net/http/httptest"
	"strings"
	"testing"
)

func TestDecodeJSON(t *testing.T) {
	t.Run("valid body", func(t *testing.T) {
		req := httptest.NewRequest("POST", "/orders", strings.NewReader(`{"name":"order"}`))
		req.Header.Set("Content-Type", "application/json")

		var payload struct {
			Name string `json:"name"`
		}

		if err := DecodeJSON(req, &payload, DefaultJSONBodyLimit); err != nil {
			t.Fatalf("DecodeJSON() error = %v", err)
		}
		if payload.Name != "order" {
			t.Fatalf("payload.Name = %q, want %q", payload.Name, "order")
		}
	})

	t.Run("trailing json rejected", func(t *testing.T) {
		req := httptest.NewRequest("POST", "/orders", strings.NewReader(`{"name":"order"}{"extra":true}`))
		req.Header.Set("Content-Type", "application/json")

		var payload map[string]any
		if err := DecodeJSON(req, &payload, DefaultJSONBodyLimit); err == nil {
			t.Fatal("DecodeJSON() error = nil, want validation error")
		}
	})

	t.Run("oversized body rejected", func(t *testing.T) {
		req := httptest.NewRequest("POST", "/orders", strings.NewReader(`{"name":"too-big"}`))
		req.Header.Set("Content-Type", "application/json")

		var payload map[string]any
		if err := DecodeJSON(req, &payload, 4); err == nil {
			t.Fatal("DecodeJSON() error = nil, want validation error")
		}
	})
}
