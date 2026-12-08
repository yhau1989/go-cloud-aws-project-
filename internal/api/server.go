package api

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/samuel/orderflow/internal/container"
	"github.com/samuel/orderflow/internal/domain"
	"github.com/samuel/orderflow/internal/security"
)

var securityHeaders = map[string]string{
	"X-Content-Type-Options":     "nosniff",
	"X-Frame-Options":            "DENY",
	"Referrer-Policy":            "no-referrer",
	"Cross-Origin-Opener-Policy": "same-origin",
	"Permissions-Policy":         "geolocation=(), microphone=(), camera=()",
	"Content-Security-Policy":    "default-src 'none'; frame-ancestors 'none'",
	"Cache-Control":              "no-store",
}

// Server wires the HTTP handlers to the application container.
type Server struct {
	container *container.Container
	mux       *http.ServeMux
}

// New builds the router.
func New(app *container.Container) *Server {
	server := &Server{container: app, mux: http.NewServeMux()}
	server.routes()
	return server
}

func (s *Server) Handler() http.Handler {
	var handler http.Handler = s.mux
	handler = s.rateLimit(handler)
	handler = securityHeadersMiddleware(handler)
	handler = requestContext(handler)
	if s.container.Settings.AllowsDevCORS() {
		handler = cors(handler)
	}
	return handler
}

func (s *Server) routes() {
	s.mux.HandleFunc("GET /health", s.health)
	s.mux.HandleFunc("GET /health/live", s.live)
	s.mux.HandleFunc("GET /health/ready", s.ready)
	s.mux.HandleFunc("GET /v1/stats/orders", s.orderStats)
	s.mux.HandleFunc("POST /v1/auth/token", s.issueToken)
	s.mux.HandleFunc("POST /v1/orders", s.createOrder)
	s.mux.HandleFunc("GET /v1/orders", s.listOrders)
	s.mux.HandleFunc("GET /v1/orders/{order_id}", s.getOrder)
	s.mux.HandleFunc("POST /v1/orders/{order_id}/place", s.placeOrder)
	s.mux.HandleFunc("POST /v1/orders/{order_id}/cancel", s.cancelOrder)
	s.mux.HandleFunc("POST /v1/orders/{order_id}/ship", s.shipOrder)
	s.mux.HandleFunc("DELETE /v1/orders/{order_id}", s.deleteOrder)
}

type statusRecorder struct {
	http.ResponseWriter
	status  int
	wrote   bool
	started time.Time
}

func (r *statusRecorder) WriteHeader(status int) {
	if r.wrote {
		return
	}
	r.Header().Set("Server-Timing", "app;dur="+strconv.FormatFloat(float64(time.Since(r.started).Microseconds())/1000, 'f', 1, 64))
	r.status = status
	r.wrote = true
	r.ResponseWriter.WriteHeader(status)
}

func (r *statusRecorder) Write(body []byte) (int, error) {
	if !r.wrote {
		r.WriteHeader(http.StatusOK)
	}
	return r.ResponseWriter.Write(body)
}

func requestContext(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestID := r.Header.Get("x-request-id")
		if requestID == "" {
			requestID = strings.ReplaceAll(newRequestID(), "-", "")
		}
		w.Header().Set("x-request-id", requestID)
		ctx := context.WithValue(r.Context(), requestIDKey, requestID)

		recorder := &statusRecorder{ResponseWriter: w, status: http.StatusOK, started: time.Now()}
		next.ServeHTTP(recorder, r.WithContext(ctx))

		slog.Info("request",
			"request_id", requestID,
			"method", r.Method,
			"path", r.URL.Path,
			"status", recorder.status,
			"duration_ms", float64(time.Since(recorder.started).Microseconds())/1000)
	})
}

func securityHeadersMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for header, value := range securityHeaders {
			w.Header().Set(header, value)
		}
		if strings.HasPrefix(r.URL.Path, "/v1/auth") {
			w.Header().Set("Cache-Control", "no-store")
		}
		next.ServeHTTP(w, r)
	})
}

func clientKey(r *http.Request) string {
	if auth := r.Header.Get("Authorization"); auth != "" {
		return "tok:" + security.Fingerprint(auth)
	}
	host := ""
	if forwarded := r.Header.Get("X-Forwarded-For"); forwarded != "" {
		host = strings.TrimSpace(strings.Split(forwarded, ",")[0])
	}
	if host == "" {
		if splitHost, _, err := net.SplitHostPort(r.RemoteAddr); err == nil {
			host = splitHost
		} else if r.RemoteAddr != "" {
			host = r.RemoteAddr
		} else {
			host = "unknown"
		}
	}
	return "ip:" + host
}

func (s *Server) rateLimit(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.container.Settings.RateLimitRPS <= 0 || s.container.Limiter == nil {
			next.ServeHTTP(w, r)
			return
		}
		if r.URL.Path == "/health" || r.URL.Path == "/health/live" {
			next.ServeHTTP(w, r)
			return
		}
		decision := s.container.Limiter.Allow(r.Context(), clientKey(r), 1)
		if !decision.Allowed {
			retryAfter := time.Duration(decision.RetryAfterMS) * time.Millisecond
			writeError(w, r, domain.NewRateLimited(retryAfter))
			return
		}
		w.Header().Set("X-RateLimit-Remaining", strconv.Itoa(decision.Remaining))
		next.ServeHTTP(w, r)
	})
}
