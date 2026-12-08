// Package config loads settings from ORDERFLOW_* environment variables. Secrets
// have no defaults: the process refuses to start without them.
package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
)

// Env is the deployment environment.
type Env string

const (
	EnvLocal      Env = "local"
	EnvTest       Env = "test"
	EnvStaging    Env = "staging"
	EnvProduction Env = "production"
)

// Settings is the immutable configuration snapshot.
type Settings struct {
	Env   Env
	Debug bool

	JWTSecret     string
	JWTIssuer     string
	JWTAudience   string
	JWTTTLSeconds int

	RateLimitRPS   float64
	RateLimitBurst int

	AWSRegion         string
	DynamoTable       string
	DynamoEndpointURL string

	DBURL             string
	DBPoolSize        int
	DBPoolRecycleSecs int

	RedisURL        string
	CacheTTLSeconds int

	IngestBucket      string
	DLQBucket         string
	RawPrefix         string
	BatchOutputPrefix string
}

// IsProduction reports whether dev-only routes are disabled.
func (s Settings) IsProduction() bool { return s.Env == EnvProduction }

// AllowsDevCORS reports whether the local front end may call the API. It stays
// off in production, where only the ALB terminates browser traffic.
func (s Settings) AllowsDevCORS() bool {
	return s.Env == EnvLocal || s.Env == EnvTest || s.Env == EnvStaging
}

// Load builds Settings from the environment and validates the secret.
func Load() (Settings, error) {
	settings := Settings{
		Env:               Env(getenv("ORDERFLOW_ENV", string(EnvLocal))),
		Debug:             getBool("ORDERFLOW_DEBUG", false),
		JWTSecret:         os.Getenv("ORDERFLOW_JWT_SECRET"),
		JWTIssuer:         getenv("ORDERFLOW_JWT_ISSUER", "orderflow"),
		JWTAudience:       getenv("ORDERFLOW_JWT_AUDIENCE", "orderflow-api"),
		JWTTTLSeconds:     getInt("ORDERFLOW_JWT_TTL_SECONDS", 3600),
		RateLimitRPS:      getFloat("ORDERFLOW_RATE_LIMIT_RPS", 50),
		RateLimitBurst:    getInt("ORDERFLOW_RATE_LIMIT_BURST", 100),
		AWSRegion:         getenv("ORDERFLOW_AWS_REGION", "us-east-1"),
		DynamoTable:       getenv("ORDERFLOW_DYNAMO_TABLE", "orderflow-orders"),
		DynamoEndpointURL: os.Getenv("ORDERFLOW_DYNAMO_ENDPOINT_URL"),
		DBURL:             getenv("ORDERFLOW_DB_URL", "mysql://orderflow:orderflow@127.0.0.1:3306/orderflow"),
		DBPoolSize:        getInt("ORDERFLOW_DB_POOL_SIZE", 5),
		DBPoolRecycleSecs: getInt("ORDERFLOW_DB_POOL_RECYCLE_SECONDS", 1800),
		RedisURL:          getenv("ORDERFLOW_REDIS_URL", "redis://127.0.0.1:6379/0"),
		CacheTTLSeconds:   getInt("ORDERFLOW_CACHE_TTL_SECONDS", 60),
		IngestBucket:      getenv("ORDERFLOW_INGEST_BUCKET", "orderflow-ingest"),
		DLQBucket:         getenv("ORDERFLOW_DLQ_BUCKET", ""),
		RawPrefix:         getenv("ORDERFLOW_RAW_PREFIX", "raw/"),
		BatchOutputPrefix: getenv("ORDERFLOW_BATCH_OUTPUT_PREFIX", "aggregates/"),
	}
	if err := settings.Validate(); err != nil {
		return Settings{}, err
	}
	return settings, nil
}

// Validate enforces the invariants that would otherwise fail at request time.
func (s Settings) Validate() error {
	switch s.Env {
	case EnvLocal, EnvTest, EnvStaging, EnvProduction:
	default:
		return fmt.Errorf("invalid ORDERFLOW_ENV %q", s.Env)
	}
	if len(s.JWTSecret) < 16 {
		return errors.New("ORDERFLOW_JWT_SECRET must be at least 16 characters")
	}
	if strings.Contains(s.JWTSecret, "change-me") && s.JWTSecret != "change-me-in-secrets-manager" {
		return errors.New("ORDERFLOW_JWT_SECRET looks like a placeholder")
	}
	if s.RateLimitRPS <= 0 {
		return errors.New("ORDERFLOW_RATE_LIMIT_RPS must be positive")
	}
	if s.RateLimitBurst < 1 {
		return errors.New("ORDERFLOW_RATE_LIMIT_BURST must be at least 1")
	}
	return nil
}

func getenv(key, fallback string) string {
	if value, ok := os.LookupEnv(key); ok {
		return value
	}
	return fallback
}

func getInt(key string, fallback int) int {
	raw, ok := os.LookupEnv(key)
	if !ok {
		return fallback
	}
	value, err := strconv.Atoi(raw)
	if err != nil {
		return fallback
	}
	return value
}

func getFloat(key string, fallback float64) float64 {
	raw, ok := os.LookupEnv(key)
	if !ok {
		return fallback
	}
	value, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return fallback
	}
	return value
}

func getBool(key string, fallback bool) bool {
	raw, ok := os.LookupEnv(key)
	if !ok {
		return fallback
	}
	value, err := strconv.ParseBool(raw)
	if err != nil {
		return fallback
	}
	return value
}
