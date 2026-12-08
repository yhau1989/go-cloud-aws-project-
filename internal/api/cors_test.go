package api

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestCORSTagsTheDevOrigin(t *testing.T) {
	var reached bool
	handler := cors(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reached = true
	}))

	request := httptest.NewRequest(http.MethodGet, "/v1/orders", nil)
	request.Header.Set("Origin", devOrigin)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)

	if !reached {
		t.Fatal("the wrapped handler should run")
	}
	if got := recorder.Header().Get("Access-Control-Allow-Origin"); got != devOrigin {
		t.Fatalf("allow-origin = %q", got)
	}
}

func TestCORSIgnoresForeignOrigins(t *testing.T) {
	handler := cors(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))

	request := httptest.NewRequest(http.MethodGet, "/v1/orders", nil)
	request.Header.Set("Origin", "https://evil.example")
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)

	if got := recorder.Header().Get("Access-Control-Allow-Origin"); got != "" {
		t.Fatalf("a foreign origin must not be echoed back, got %q", got)
	}
}

func TestCORSAnswersPreflightWithoutCallingTheHandler(t *testing.T) {
	var reached bool
	handler := cors(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reached = true
	}))

	request := httptest.NewRequest(http.MethodOptions, "/v1/orders", nil)
	request.Header.Set("Origin", devOrigin)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)

	if reached {
		t.Fatal("preflight should not reach the API handler")
	}
	if recorder.Code != http.StatusNoContent {
		t.Fatalf("status = %d", recorder.Code)
	}
}
