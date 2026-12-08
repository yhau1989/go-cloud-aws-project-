// Package container is the composition root: it builds the object graph once per
// process and owns the resources that need closing.
package container

import (
	"context"
	"encoding/json"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"

	"github.com/samuel/orderflow/internal/config"
	"github.com/samuel/orderflow/internal/domain"
	"github.com/samuel/orderflow/internal/patterns"
	"github.com/samuel/orderflow/internal/security"
	"github.com/samuel/orderflow/internal/service"
	"github.com/samuel/orderflow/internal/storage"
)

// Limiter is the request budget contract shared by local and Redis limiters.
type Limiter interface {
	Allow(ctx context.Context, key string, cost int) patterns.Decision
}

// Projection is the Aurora read model plus the stats port.
type Projection interface {
	domain.OrderProjection
	domain.StatsRepository
}

// Container holds every shared dependency.
type Container struct {
	Settings   config.Settings
	Tokens     *security.TokenService
	Orders     *service.OrderService
	Repo       domain.OrderStore
	Cache      storage.Cache
	Limiter    Limiter
	Projection Projection
	Stats      domain.StatsRepository
	Publisher  service.Publisher

	closeFns []func()
}

// Close releases resources. It is safe to call more than once.
func (c *Container) Close() {
	for _, closeFn := range c.closeFns {
		closeFn()
	}
	c.closeFns = nil
}

type localLimiter struct {
	bucket *patterns.TokenBucketLimiter
}

func (l localLimiter) Allow(ctx context.Context, key string, cost int) patterns.Decision {
	return l.bucket.Allow(key, cost)
}

// BuildLocal builds a container with no external dependencies.
func BuildLocal(settings config.Settings) (*Container, error) {
	tokens, err := security.NewTokenService(
		settings.JWTSecret, settings.JWTIssuer, settings.JWTAudience, settings.JWTTTLSeconds, nil)
	if err != nil {
		return nil, err
	}
	repo := storage.NewInMemoryOrderRepository()
	cache := storage.NewInMemoryCache()
	publisher := &service.LogPublisher{}
	orders := service.NewOrderService(repo, nil, publisher, nil)
	return &Container{
		Settings:  settings,
		Tokens:    tokens,
		Orders:    orders,
		Repo:      repo,
		Cache:     cache,
		Limiter:   localLimiter{bucket: patterns.NewTokenBucketLimiter(settings.RateLimitRPS, settings.RateLimitBurst, nil)},
		Stats:     storage.NewInMemoryStatsRepository(),
		Publisher: publisher,
	}, nil
}

// Build chooses the local or AWS graph based on the environment.
func Build(settings config.Settings) (*Container, error) {
	if settings.Env == config.EnvLocal || settings.Env == config.EnvTest {
		return BuildLocal(settings)
	}
	return buildAWS(settings)
}

func buildAWS(settings config.Settings) (*Container, error) {
	ctx := context.Background()
	tokens, err := security.NewTokenService(
		settings.JWTSecret, settings.JWTIssuer, settings.JWTAudience, settings.JWTTTLSeconds, nil)
	if err != nil {
		return nil, err
	}

	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(settings.AWSRegion))
	if err != nil {
		return nil, err
	}
	dynamoClient := dynamodb.NewFromConfig(awsCfg, func(options *dynamodb.Options) {
		if settings.DynamoEndpointURL != "" {
			options.BaseEndpoint = aws.String(settings.DynamoEndpointURL)
		}
	})
	table := storage.NewDynamoDBTable(dynamoClient, settings.DynamoTable)
	repo := storage.NewDynamoOrderRepository(table)

	redisClient, err := storage.NewGoRedisFromURL(settings.RedisURL)
	if err != nil {
		return nil, err
	}
	redisAdapter := storage.NewGoRedisClient(redisClient)
	cache := storage.NewRedisCache(redisAdapter)
	limiter := storage.NewRedisRateLimiter(redisAdapter, settings.RateLimitRPS, settings.RateLimitBurst)

	dsn, err := storage.BuildMySQLDSN(settings.DBURL)
	if err != nil {
		return nil, err
	}
	db, err := storage.OpenMySQL(dsn, settings.DBPoolSize, time.Duration(settings.DBPoolRecycleSecs)*time.Second)
	if err != nil {
		return nil, err
	}
	projection := storage.NewSQLProjection(&storage.SQLRunnerDB{DB: db}, storage.DialectMySQL, nil)

	publisher := &service.LogPublisher{}
	loader := func(ctx context.Context, orderID string) (string, error) {
		parsed, err := domain.ParseUUID(orderID)
		if err != nil {
			return "", err
		}
		order, err := repo.Get(ctx, parsed)
		if err != nil {
			return "", err
		}
		payload, err := json.Marshal(order.ToRecord())
		if err != nil {
			return "", err
		}
		return string(payload), nil
	}
	reader := storage.NewCachedOrderReader(cache, loader, settings.CacheTTLSeconds)
	orders := service.NewOrderService(repo, projection, publisher, reader)

	return &Container{
		Settings:   settings,
		Tokens:     tokens,
		Orders:     orders,
		Repo:       repo,
		Cache:      cache,
		Limiter:    limiter,
		Projection: projection,
		Stats:      projection,
		Publisher:  publisher,
		closeFns: []func(){
			func() { _ = db.Close() },
			func() { _ = redisClient.Close() },
		},
	}, nil
}
