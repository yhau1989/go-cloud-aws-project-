package config

import (
	"strings"
	"testing"
)

func TestLoadRequiresASecret(t *testing.T) {
	t.Setenv("ORDERFLOW_ENV", "test")
	t.Setenv("ORDERFLOW_JWT_SECRET", "")

	if _, err := Load(); err == nil {
		t.Fatal("expected Load to fail without a secret")
	}
}

func TestLoadRejectsShortSecret(t *testing.T) {
	t.Setenv("ORDERFLOW_ENV", "test")
	t.Setenv("ORDERFLOW_JWT_SECRET", "too-short")

	if _, err := Load(); err == nil {
		t.Fatal("expected Load to reject a short secret")
	}
}

func TestLoadAcceptsAFullEnvironment(t *testing.T) {
	t.Setenv("ORDERFLOW_ENV", "staging")
	t.Setenv("ORDERFLOW_JWT_SECRET", strings.Repeat("s", 32))
	t.Setenv("ORDERFLOW_RATE_LIMIT_RPS", "25.5")
	t.Setenv("ORDERFLOW_RATE_LIMIT_BURST", "50")

	settings, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if settings.Env != EnvStaging {
		t.Fatalf("env = %q", settings.Env)
	}
	if settings.RateLimitRPS != 25.5 || settings.RateLimitBurst != 50 {
		t.Fatalf("rate limit = %v/%v", settings.RateLimitRPS, settings.RateLimitBurst)
	}
}

func TestValidateRejectsUnknownEnv(t *testing.T) {
	settings := Settings{Env: "production-ish", JWTSecret: strings.Repeat("s", 32), RateLimitRPS: 1, RateLimitBurst: 1}
	if err := settings.Validate(); err == nil {
		t.Fatal("expected an unknown env to fail")
	}
}

func TestValidateRejectsPlaceholderSecret(t *testing.T) {
	settings := Settings{Env: EnvLocal, JWTSecret: "change-me-before-deploy", RateLimitRPS: 1, RateLimitBurst: 1}
	if err := settings.Validate(); err == nil {
		t.Fatal("expected a placeholder secret to fail")
	}
}

func TestValidateRejectsNonPositiveLimits(t *testing.T) {
	base := Settings{Env: EnvLocal, JWTSecret: strings.Repeat("s", 32), RateLimitRPS: 1, RateLimitBurst: 1}

	noRPS := base
	noRPS.RateLimitRPS = 0
	if err := noRPS.Validate(); err == nil {
		t.Fatal("expected a zero rate to fail")
	}

	noBurst := base
	noBurst.RateLimitBurst = 0
	if err := noBurst.Validate(); err == nil {
		t.Fatal("expected a zero burst to fail")
	}
}

func TestEnvironmentPredicates(t *testing.T) {
	if !(Settings{Env: EnvProduction}).IsProduction() {
		t.Fatal("production must report as production")
	}
	if (Settings{Env: EnvStaging}).IsProduction() {
		t.Fatal("staging is not production")
	}
	for _, env := range []Env{EnvLocal, EnvTest, EnvStaging} {
		if !(Settings{Env: env}).AllowsDevCORS() {
			t.Fatalf("%q should allow the dev origin", env)
		}
	}
	if (Settings{Env: EnvProduction}).AllowsDevCORS() {
		t.Fatal("production must not answer cross-origin browser calls")
	}
}

func TestMalformedNumbersFallBackToDefaults(t *testing.T) {
	t.Setenv("ORDERFLOW_ENV", "test")
	t.Setenv("ORDERFLOW_JWT_SECRET", strings.Repeat("s", 32))
	t.Setenv("ORDERFLOW_RATE_LIMIT_RPS", "not-a-number")
	t.Setenv("ORDERFLOW_DB_POOL_SIZE", "also-not-a-number")

	settings, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if settings.RateLimitRPS != 50 {
		t.Fatalf("RateLimitRPS = %v, want the default 50", settings.RateLimitRPS)
	}
	if settings.DBPoolSize != 5 {
		t.Fatalf("DBPoolSize = %d, want the default 5", settings.DBPoolSize)
	}
}
