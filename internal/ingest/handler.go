package ingest

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"path"
	"time"

	"github.com/samuel/orderflow/internal/storage"
)

// BatchSize is DynamoDB's per-request write limit.
const BatchSize = 25

// MaxObjectBytes guards against an oversized drop.
const MaxObjectBytes = 512 * 1024 * 1024

// maxRejectsKept bounds the reject payload written to the DLQ.
const maxRejectsKept = 1000

// S3Reader is the subset of the S3 client the handler needs.
type S3Reader interface {
	HeadObject(ctx context.Context, bucket, key string) (int64, error)
	GetObject(ctx context.Context, bucket, key string) (io.ReadCloser, error)
}

// S3Writer is the S3 sink for rejects.
type S3Writer interface {
	PutObject(ctx context.Context, bucket, key string, body []byte, contentType string) error
}

// HandlerSettings are the ingest Lambda's environment values.
type HandlerSettings struct {
	Table     string
	Region    string
	DLQBucket string
	RawPrefix string
}

// Handler processes S3 ObjectCreated events.
type Handler struct {
	Table    storage.DynamoTable
	Reader   S3Reader
	Writer   S3Writer
	Settings HandlerSettings
}

// ObjectResult is what happened to one delivered object.
type ObjectResult struct {
	Key      string `json:"key"`
	Parsed   int    `json:"parsed"`
	Written  int    `json:"written"`
	Rejected int    `json:"rejected"`
	Skipped  bool   `json:"skipped,omitempty"`
	TooLarge bool   `json:"too_large,omitempty"`
}

// Result is the summary of an event run.
type Result struct {
	Processed int            `json:"processed"`
	Objects   []ObjectResult `json:"objects"`
}

// reject is one line the parser refused, kept for the DLQ payload.
type reject struct {
	OrderID string `json:"order_id,omitempty"`
	Line    int    `json:"line,omitempty"`
	Reason  string `json:"reason"`
}

// Handle ingests every object in the event and reports per-object counts.
func (h *Handler) Handle(ctx context.Context, event Event) (Result, error) {
	targets, err := event.Targets()
	if err != nil {
		return Result{}, err
	}

	result := Result{Objects: make([]ObjectResult, 0, len(targets))}
	for _, target := range targets {
		object, err := h.ingestObject(ctx, target)
		if err != nil {
			return Result{}, err
		}
		result.Objects = append(result.Objects, object)
	}
	result.Processed = len(result.Objects)
	return result, nil
}

func (h *Handler) ingestObject(ctx context.Context, target Target) (ObjectResult, error) {
	outcome := ObjectResult{Key: target.Key}

	if h.alreadyIngested(ctx, target.Key, target.ETag) {
		slog.Info("skipping duplicate delivery", "key", target.Key, "etag", target.ETag)
		outcome.Skipped = true
		return outcome, nil
	}

	size, err := h.Reader.HeadObject(ctx, target.Bucket, target.Key)
	if err != nil {
		return outcome, err
	}
	if size > MaxObjectBytes {
		h.sendToDLQ(ctx, target, []byte("object exceeds size limit"))
		outcome.TooLarge = true
		return outcome, nil
	}

	counts, rejects, err := h.streamInto(ctx, target)
	if err != nil {
		return outcome, err
	}

	outcome.Parsed = counts.parsed
	outcome.Written = counts.written
	outcome.Rejected = counts.rejected

	if len(rejects) > 0 {
		if err := h.writeRejects(ctx, target, rejects); err != nil {
			return outcome, err
		}
	}
	if err := h.markIngested(ctx, target.Key, target.ETag, counts.written, counts.rejected); err != nil {
		return outcome, err
	}

	slog.Info("ingest summary",
		"key", target.Key,
		"parsed", counts.parsed,
		"written", counts.written,
		"rejected", counts.rejected,
	)
	return outcome, nil
}

// objectCounts is the tally for one object. rejected counts every refused line,
// while the retained rejects are capped: a truncated DLQ payload must not make
// the counters lie.
type objectCounts struct {
	parsed   int
	written  int
	rejected int
}

// streamInto reads the object line by line and writes it in DynamoDB-sized
// batches, so a large drop never lands in memory whole.
func (h *Handler) streamInto(ctx context.Context, target Target) (objectCounts, []reject, error) {
	var counts objectCounts

	body, err := h.Reader.GetObject(ctx, target.Bucket, target.Key)
	if err != nil {
		return counts, nil, err
	}
	defer body.Close()

	report := &ParseReport{}
	rejects := make([]reject, 0)
	chunk := make([]map[string]any, 0, BatchSize)
	written := 0

	var writeErr error
	flush := func() bool {
		if len(chunk) == 0 {
			return true
		}
		if err := h.Table.BatchPut(ctx, chunk); err != nil {
			writeErr = err
			return false
		}
		written += len(chunk)
		chunk = chunk[:0]
		return true
	}

	invalidOrders := 0
	keep := func(rej reject) {
		if len(rejects) < maxRejectsKept {
			rejects = append(rejects, rej)
		}
	}

	IterRecords(body, report, func(line int, reason string) {
		keep(reject{Line: line, Reason: reason})
	}, func(raw map[string]any) bool {
		order, err := ParseOrder(raw)
		if err != nil {
			invalidOrders++
			keep(reject{OrderID: asString(raw["order_id"]), Reason: err.Error()})
			return true
		}
		chunk = append(chunk, orderItem(order, target))
		if len(chunk) < BatchSize {
			return true
		}
		return flush()
	})

	if writeErr != nil {
		return counts, nil, writeErr
	}
	if !flush() {
		return counts, nil, writeErr
	}

	counts.parsed = report.Parsed
	counts.written = written
	counts.rejected = report.Rejected + invalidOrders
	return counts, rejects, nil
}

func (h *Handler) writeRejects(ctx context.Context, target Target, rejects []reject) error {
	payload, err := json.Marshal(rejects)
	if err != nil {
		return err
	}
	h.sendToDLQ(ctx, target, payload)
	return nil
}

func orderItem(order RawOrder, target Target) map[string]any {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	exponent := order.Currency.Exponent()
	lines := make([]any, 0, len(order.Lines))
	for _, line := range order.Lines {
		lines = append(lines, map[string]any{
			"sku":        line.SKU,
			"quantity":   line.Quantity,
			"unit_price": line.UnitPrice.StringFixed(exponent),
			"currency":   string(line.Currency),
		})
	}
	return map[string]any{
		"pk":           "ORDER#" + order.OrderID,
		"sk":           "META",
		"order_id":     order.OrderID,
		"customer_id":  order.CustomerID,
		"status":       "placed",
		"currency":     string(order.Currency),
		"total_amount": order.Total().StringFixed(exponent),
		"lines":        lines,
		"version":      1,
		"created_at":   now,
		"updated_at":   now,
		"gsi1pk":       "CUSTOMER#" + order.CustomerID,
		"gsi1sk":       now,
		"source":       "s3://" + target.Bucket + "/" + target.Key,
	}
}

func (h *Handler) alreadyIngested(ctx context.Context, key, etag string) bool {
	item, err := h.Table.GetItem(ctx, "INGEST#"+key+"#"+etag, "MARKER", "")
	if err != nil {
		return false
	}
	return item != nil
}

func (h *Handler) markIngested(ctx context.Context, key, etag string, written, rejected int) error {
	now := time.Now().UTC()
	return h.Table.PutItem(ctx, map[string]any{
		"pk":           "INGEST#" + key + "#" + etag,
		"sk":           "MARKER",
		"written":      written,
		"rejected":     rejected,
		"completed_at": now.Format(time.RFC3339Nano),
		"ttl":          now.Unix() + 90*24*3600,
	}, storage.PutOptions{})
}

func (h *Handler) sendToDLQ(ctx context.Context, target Target, payload []byte) {
	bucket := h.Settings.DLQBucket
	if bucket == "" {
		bucket = target.Bucket
	}
	now := time.Now().UTC()
	key := fmt.Sprintf("rejects/%04d/%02d/%02d/%s.rejects.json",
		now.Year(), int(now.Month()), now.Day(), path.Base(target.Key))
	if err := h.Writer.PutObject(ctx, bucket, key, payload, "application/json"); err != nil {
		slog.Error("failed to write rejects to DLQ", "key", key, "error", err)
	}
}

func asString(value any) string {
	text, _ := value.(string)
	return text
}
