package api

import (
	"net/http"
	"strconv"

	"github.com/samuel/orderflow/internal/container"
	"github.com/samuel/orderflow/internal/domain"
	"github.com/samuel/orderflow/internal/security"
	"github.com/samuel/orderflow/internal/version"
)

func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	checks := map[string]string{"cache": cacheStatus(s.container)}
	status := "ok"
	for _, value := range checks {
		if value != "ok" {
			status = "degraded"
		}
	}
	writeJSON(w, http.StatusOK, HealthResponse{Status: status, Version: version.Version, Checks: checks})
}

func (s *Server) live(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) ready(w http.ResponseWriter, r *http.Request) {
	checks := map[string]string{"cache": cacheStatus(s.container)}
	statusCode := http.StatusOK
	if s.container.Repo == nil {
		checks["orders_store"] = "unavailable"
		statusCode = http.StatusServiceUnavailable
	} else {
		checks["orders_store"] = "ok"
	}
	status := "ok"
	for _, value := range checks {
		if value != "ok" {
			status = "degraded"
		}
	}
	writeJSON(w, statusCode, HealthResponse{Status: status, Version: version.Version, Checks: checks})
}

func cacheStatus(app *container.Container) string {
	if app.Cache != nil && app.Cache.Degraded() {
		return "degraded"
	}
	return "ok"
}

func (s *Server) orderStats(w http.ResponseWriter, r *http.Request) {
	if _, err := s.principal(r, "orders:read"); err != nil {
		writeError(w, r, err)
		return
	}
	sinceDays := 7
	if raw := r.URL.Query().Get("since_days"); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 1 || parsed > 365 {
			writeError(w, r, newValidationFailure("since_days", "must be between 1 and 365", "invalid_value"))
			return
		}
		sinceDays = parsed
	}

	var byStatus map[string]int
	var err error
	if s.container.Projection != nil {
		byStatus, err = s.container.Projection.CountByStatus(r.Context(), sinceDays)
	} else {
		byStatus, err = s.container.Repo.CountByStatus(r.Context(), sinceDays)
	}
	if err != nil {
		writeError(w, r, err)
		return
	}
	total := 0
	for _, count := range byStatus {
		total += count
	}
	writeJSON(w, http.StatusOK, StatsResponse{SinceDays: sinceDays, ByStatus: byStatus, TotalOrders: total})
}

func (s *Server) issueToken(w http.ResponseWriter, r *http.Request) {
	if s.container.Settings.IsProduction() {
		writeError(w, r, domain.NewPermissionDenied("token minting is disabled in production"))
		return
	}
	var payload TokenRequest
	if err := decodeJSON(r, &payload); err != nil {
		writeError(w, r, err)
		return
	}
	if payload.Subject == "" || len([]rune(payload.Subject)) > 128 {
		writeError(w, r, newValidationFailure("subject", "must be between 1 and 128 characters", "invalid_value"))
		return
	}
	if len(payload.APIKey) < 8 {
		writeError(w, r, newValidationFailure("api_key", "must be at least 8 characters", "invalid_value"))
		return
	}
	role, err := domain.ParseRole(payload.Role)
	if err != nil {
		writeError(w, r, newValidationFailure("role", "unknown role", "invalid_value"))
		return
	}
	if !security.ConstantTimeEquals(payload.APIKey, s.container.Settings.JWTSecret) {
		writeError(w, r, domain.NewPermissionDenied("invalid api key"))
		return
	}
	token, err := s.container.Tokens.Issue(payload.Subject, role)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, TokenResponse{
		AccessToken: token,
		TokenType:   "bearer",
		ExpiresIn:   s.container.Settings.JWTTTLSeconds,
	})
}
