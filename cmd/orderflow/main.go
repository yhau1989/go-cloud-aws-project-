// Command orderflow runs every deployable process: the REST API, the gRPC
// server, the daily aggregation job and the S3 ingest handler.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"

	"github.com/samuel/orderflow/internal/api"
	"github.com/samuel/orderflow/internal/awsx"
	"github.com/samuel/orderflow/internal/batch"
	"github.com/samuel/orderflow/internal/config"
	"github.com/samuel/orderflow/internal/container"
	"github.com/samuel/orderflow/internal/grpcapi"
	"github.com/samuel/orderflow/internal/ingest"
	"github.com/samuel/orderflow/internal/storage"
	"github.com/samuel/orderflow/internal/version"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "api":
		err = runAPI(os.Args[2:])
	case "grpc":
		err = runGRPC(os.Args[2:])
	case "aggregate":
		err = runAggregate(os.Args[2:])
	case "ingest":
		err = runIngest(os.Args[2:])
	case "version":
		fmt.Println(version.Version)
	case "help", "-h", "--help":
		usage()
	default:
		usage()
		os.Exit(2)
	}
	if err != nil {
		slog.Error("command failed", "error", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: orderflow <api|grpc|aggregate|ingest|version> [flags]")
}

func loadSettings() (config.Settings, error) {
	settings, err := config.Load()
	if err != nil {
		return config.Settings{}, err
	}
	level := slog.LevelInfo
	if settings.Debug {
		level = slog.LevelDebug
	}
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level})))
	return settings, nil
}

func runAPI(args []string) error {
	flags := flag.NewFlagSet("api", flag.ExitOnError)
	port := flags.Int("port", 8080, "listen port")
	if err := flags.Parse(args); err != nil {
		return err
	}
	settings, err := loadSettings()
	if err != nil {
		return err
	}
	app, err := container.Build(settings)
	if err != nil {
		return err
	}
	defer app.Close()

	server := &http.Server{
		Addr:              fmt.Sprintf(":%d", *port),
		Handler:           api.New(app).Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	errs := make(chan error, 1)
	go func() {
		slog.Info("api listening", "port", *port, "env", settings.Env, "version", version.Version)
		errs <- server.ListenAndServe()
	}()
	select {
	case err := <-errs:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			return err
		}
	}
	return nil
}

func runGRPC(args []string) error {
	flags := flag.NewFlagSet("grpc", flag.ExitOnError)
	port := flags.Int("port", 50051, "listen port")
	if err := flags.Parse(args); err != nil {
		return err
	}
	settings, err := loadSettings()
	if err != nil {
		return err
	}
	app, err := container.Build(settings)
	if err != nil {
		return err
	}
	defer app.Close()

	listener, err := net.Listen("tcp", fmt.Sprintf(":%d", *port))
	if err != nil {
		return err
	}
	server := grpcapi.NewServer(app)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	errs := make(chan error, 1)
	go func() {
		slog.Info("grpc server listening", "port", *port)
		errs <- server.Serve(listener)
	}()
	select {
	case err := <-errs:
		return err
	case <-ctx.Done():
		server.GracefulStop()
		return nil
	}
}

func awsClients(settings config.Settings) (*dynamodb.Client, *awsx.S3Client, error) {
	awsCfg, err := awsconfig.LoadDefaultConfig(context.Background(), awsconfig.WithRegion(settings.AWSRegion))
	if err != nil {
		return nil, nil, err
	}
	dynamoClient := dynamodb.NewFromConfig(awsCfg, func(options *dynamodb.Options) {
		if settings.DynamoEndpointURL != "" {
			options.BaseEndpoint = aws.String(settings.DynamoEndpointURL)
		}
	})
	return dynamoClient, awsx.NewS3Client(awsCfg, ""), nil
}

func runAggregate(args []string) error {
	flags := flag.NewFlagSet("aggregate", flag.ExitOnError)
	day := flags.String("day", "", "ISO date to aggregate (default: yesterday)")
	bucket := flags.String("bucket", "", "output bucket")
	prefix := flags.String("prefix", "", "output prefix")
	if err := flags.Parse(args); err != nil {
		return err
	}
	settings, err := loadSettings()
	if err != nil {
		return err
	}
	if *bucket == "" {
		*bucket = settings.IngestBucket
	}
	if *prefix == "" {
		*prefix = settings.BatchOutputPrefix
	}

	ctx := context.Background()
	dynamoClient, s3Client, err := awsClients(settings)
	if err != nil {
		return err
	}
	table := storage.NewDynamoDBTable(dynamoClient, settings.DynamoTable)

	dsn, err := storage.BuildMySQLDSN(settings.DBURL)
	if err != nil {
		return err
	}
	db, err := storage.OpenMySQL(dsn, settings.DBPoolSize, time.Duration(settings.DBPoolRecycleSecs)*time.Second)
	if err != nil {
		return err
	}
	defer db.Close()
	stats := storage.NewSQLProjection(&storage.SQLRunnerDB{DB: db}, storage.DialectMySQL, nil)

	result, err := batch.Run(ctx, table, stats, s3Client, *bucket, *prefix, *day)
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(os.Stdout)
	return encoder.Encode(result)
}

func runIngest(args []string) error {
	flags := flag.NewFlagSet("ingest", flag.ExitOnError)
	eventPath := flags.String("event", "-", "path to the S3 event JSON, or - for stdin")
	if err := flags.Parse(args); err != nil {
		return err
	}
	settings, err := loadSettings()
	if err != nil {
		return err
	}

	var reader io.Reader = os.Stdin
	if *eventPath != "-" {
		file, err := os.Open(*eventPath)
		if err != nil {
			return err
		}
		defer file.Close()
		reader = file
	}
	body, err := io.ReadAll(reader)
	if err != nil {
		return err
	}
	event, err := ingest.ParseEvent(body)
	if err != nil {
		return err
	}

	dynamoClient, s3Client, err := awsClients(settings)
	if err != nil {
		return err
	}
	handler := &ingest.Handler{
		Table:  storage.NewDynamoDBTable(dynamoClient, settings.DynamoTable),
		Reader: s3Client,
		Writer: s3Client,
		Settings: ingest.HandlerSettings{
			Table:     settings.DynamoTable,
			Region:    settings.AWSRegion,
			DLQBucket: settings.DLQBucket,
			RawPrefix: settings.RawPrefix,
		},
	}
	result, err := handler.Handle(context.Background(), event)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(result)
}
