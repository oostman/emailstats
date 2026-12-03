package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestSpanName(t *testing.T) {
	mux := http.NewServeMux()
	addRoutes(mux, nil, nil, nil)
	tests := []struct {
		method, target, want string
	}{
		{"POST", "/start", "POST /start"},
		{"GET", "/status", "GET /status"},
		{"GET", "/top-senders", "GET /top-senders"},
		{"GET", "/start", "unmatched route"},
		{"GET", "/does-not-exist", "unmatched route"},
		{"GET", "/status/12345", "unmatched route"},
	}
	for _, tt := range tests {
		t.Run(tt.method+" "+tt.target, func(t *testing.T) {
			if got := spanName(mux, httptest.NewRequest(tt.method, tt.target, nil)); got != tt.want {
				t.Errorf("spanName() = %q, want %q", got, tt.want)
			}
		})
	}
}
