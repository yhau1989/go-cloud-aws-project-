package ingest

import (
	"context"
	"encoding/json"
	"io"
	"strings"
	"testing"

	"github.com/samuel/orderflow/internal/storage"
)

type fakeS3 struct {
	objects map[string][]byte
	written map[string][]byte
}

func (s *fakeS3) HeadObject(ctx context.Context, bucket, key string) (int64, error) {
	return int64(len(s.objects[key])), nil
}

func (s *fakeS3) GetObject(ctx context.Context, bucket, key string) (io.ReadCloser, error) {
	return io.NopCloser(strings.NewReader(string(s.objects[key]))), nil
}

func (s *fakeS3) PutObject(ctx context.Context, bucket, key string, body []byte, contentType string) error {
	s.written[key] = body
	return nil
}

const goodRecord = `{"order_id":"123e4567-e89b-12d3-a456-426614174000","customer_id":"cus_1","currency":"USD","lines":[{"sku":"SKU-1","quantity":2,"unit_price":"10.00"}]}`

func newFakeS3() *fakeS3 {
	return &fakeS3{objects: map[string][]byte{}, written: map[string][]byte{}}
}

func eventFor(bucket, key, etag string) Event {
	record := EventRecord{}
	record.S3.Bucket.Name = bucket
	record.S3.Object.Key = key
	record.S3.Object.ETag = etag
	return Event{Records: []EventRecord{record}}
}

func TestHandleIngestsValidAndRejectsInvalid(t *testing.T) {
	table := storage.NewFakeDynamoTable()
	s3 := newFakeS3()
	s3.objects["raw/drop.ndjson"] = []byte(goodRecord + "\n" + `{"order_id":"missing-customer"}` + "\n")

	handler := &Handler{
		Table:  table,
		Reader: s3,
		Writer: s3,
		Settings: HandlerSettings{
			Table:  "orders",
			Region: "us-east-1",
		},
	}

	result, err := handler.Handle(context.Background(), eventFor("bucket", "raw%2Fdrop.ndjson", `"etag-1"`))
	if err != nil {
		t.Fatalf("handle: %v", err)
	}
	if result.Processed != 1 {
		t.Fatalf("processed = %d", result.Processed)
	}
	if result.Objects[0].Written != 1 || result.Objects[0].Rejected != 1 {
		t.Fatalf("object result = %+v", result.Objects[0])
	}

	order, err := table.GetItem(context.Background(), "ORDER#123e4567-e89b-12d3-a456-426614174000", "META", "")
	if err != nil {
		t.Fatalf("get order: %v", err)
	}
	if order == nil || order["status"] != "placed" || order["total_amount"] != "20.00" {
		t.Fatalf("unexpected order item: %v", order)
	}

	marker, err := table.GetItem(context.Background(), "INGEST#raw/drop.ndjson#etag-1", "MARKER", "")
	if err != nil || marker == nil {
		t.Fatalf("expected ingest marker, got %v (%v)", marker, err)
	}
	if len(s3.written) != 1 {
		t.Fatalf("expected one rejects object, got %v", s3.written)
	}
}

func TestHandleSkipsDuplicateDelivery(t *testing.T) {
	table := storage.NewFakeDynamoTable()
	s3 := newFakeS3()
	s3.objects["raw/drop.ndjson"] = []byte(goodRecord + "\n")
	handler := &Handler{Table: table, Reader: s3, Writer: s3}
	event := eventFor("bucket", "raw/drop.ndjson", `"etag-1"`)

	if _, err := handler.Handle(context.Background(), event); err != nil {
		t.Fatalf("first handle: %v", err)
	}
	result, err := handler.Handle(context.Background(), event)
	if err != nil {
		t.Fatalf("second handle: %v", err)
	}
	if !result.Objects[0].Skipped {
		t.Fatalf("expected the duplicate to be skipped, got %+v", result.Objects[0])
	}
	if result.Objects[0].Written != 0 {
		t.Fatalf("duplicate wrote %d rows", result.Objects[0].Written)
	}
}

func TestHandleCountsEveryRejectButCapsTheDLQPayload(t *testing.T) {
	table := storage.NewFakeDynamoTable()
	s3 := newFakeS3()
	lines := make([]string, 0, maxRejectsKept+50)
	for i := 0; i < maxRejectsKept+50; i++ {
		lines = append(lines, `{"order_id":"no-customer"}`)
	}
	s3.objects["raw/bad.ndjson"] = []byte(strings.Join(lines, "\n") + "\n")

	handler := &Handler{Table: table, Reader: s3, Writer: s3}
	result, err := handler.Handle(context.Background(), eventFor("bucket", "raw/bad.ndjson", "etag-3"))
	if err != nil {
		t.Fatalf("handle: %v", err)
	}

	if result.Objects[0].Rejected != maxRejectsKept+50 {
		t.Fatalf("rejected = %d, want %d", result.Objects[0].Rejected, maxRejectsKept+50)
	}
	if result.Objects[0].Written != 0 {
		t.Fatalf("written = %d", result.Objects[0].Written)
	}

	var payload []reject
	for _, body := range s3.written {
		if err := json.Unmarshal(body, &payload); err != nil {
			t.Fatalf("decode rejects: %v", err)
		}
	}
	if len(payload) != maxRejectsKept {
		t.Fatalf("DLQ payload holds %d rejects, want %d", len(payload), maxRejectsKept)
	}
}

func TestHandleRecordsMalformedLinesInTheDLQ(t *testing.T) {
	table := storage.NewFakeDynamoTable()
	s3 := newFakeS3()
	s3.objects["raw/mixed.ndjson"] = []byte(goodRecord + "\nnot-json\n")

	handler := &Handler{Table: table, Reader: s3, Writer: s3}
	result, err := handler.Handle(context.Background(), eventFor("bucket", "raw/mixed.ndjson", "etag-4"))
	if err != nil {
		t.Fatalf("handle: %v", err)
	}
	if result.Objects[0].Written != 1 || result.Objects[0].Rejected != 1 {
		t.Fatalf("object result = %+v", result.Objects[0])
	}

	var payload []reject
	for _, body := range s3.written {
		if err := json.Unmarshal(body, &payload); err != nil {
			t.Fatalf("decode rejects: %v", err)
		}
	}
	if len(payload) != 1 {
		t.Fatalf("rejects = %v", payload)
	}
	if payload[0].Line != 2 || !strings.Contains(payload[0].Reason, "invalid json") {
		t.Fatalf("reject = %+v", payload[0])
	}
}

func TestHandleRejectsOversizedObject(t *testing.T) {
	table := storage.NewFakeDynamoTable()
	s3 := newFakeS3()
	s3.objects["raw/huge.ndjson"] = make([]byte, MaxObjectBytes+1)
	handler := &Handler{Table: table, Reader: s3, Writer: s3}

	result, err := handler.Handle(context.Background(), eventFor("bucket", "raw/huge.ndjson", "etag-2"))
	if err != nil {
		t.Fatalf("handle: %v", err)
	}
	if !result.Objects[0].TooLarge {
		t.Fatalf("expected the object to be flagged, got %+v", result.Objects[0])
	}
	if len(s3.written) != 1 {
		t.Fatalf("expected a DLQ object, got %d", len(s3.written))
	}
}

func TestHandleRejectsEventWithoutTarget(t *testing.T) {
	handler := &Handler{Table: storage.NewFakeDynamoTable(), Reader: newFakeS3(), Writer: newFakeS3()}
	if _, err := handler.Handle(context.Background(), eventFor("", "", "")); err == nil {
		t.Fatal("expected a record without bucket or key to fail")
	}
}

func TestParseEventDecodesS3Notification(t *testing.T) {
	body := []byte(`{"Records":[{"s3":{"bucket":{"name":"drop"},"object":{"key":"raw%2Fa.ndjson","eTag":"\"abc\""}}}]}`)
	event, err := ParseEvent(body)
	if err != nil {
		t.Fatalf("ParseEvent: %v", err)
	}
	targets, err := event.Targets()
	if err != nil {
		t.Fatalf("Targets: %v", err)
	}
	if len(targets) != 1 {
		t.Fatalf("targets = %d", len(targets))
	}
	if targets[0].Bucket != "drop" || targets[0].Key != "raw/a.ndjson" || targets[0].ETag != "abc" {
		t.Fatalf("target = %+v", targets[0])
	}
}

func TestTargetsRejectsRecordsMissingBucketOrKey(t *testing.T) {
	for _, body := range []string{
		`{"Records":[{"s3":{"bucket":{"name":""},"object":{"key":"raw/a.ndjson","eTag":"abc"}}}]}`,
		`{"Records":[{"s3":{"bucket":{"name":"drop"},"object":{"key":"","eTag":"abc"}}}]}`,
	} {
		event, err := ParseEvent([]byte(body))
		if err != nil {
			t.Fatalf("ParseEvent: %v", err)
		}
		if _, err := event.Targets(); err == nil {
			t.Fatalf("expected an error for %s", body)
		}
	}
}

func TestParseEventRejectsEmptyPayload(t *testing.T) {
	if _, err := ParseEvent([]byte(`{"Records":[]}`)); err == nil {
		t.Fatal("expected an event with no records to fail")
	}
	if _, err := ParseEvent([]byte(`not json`)); err == nil {
		t.Fatal("expected malformed JSON to fail")
	}
}

func TestIterRecordsReportsMalformedLines(t *testing.T) {
	report := &ParseReport{}
	var seen []map[string]any
	var lineRejects int
	IterRecords(strings.NewReader("not-json\n{\"a\":1}\n[]\n"), report, func(int, string) { lineRejects++ }, func(record map[string]any) bool {
		seen = append(seen, record)
		return true
	})
	if len(seen) != 1 || seen[0]["a"] != float64(1) {
		t.Fatalf("unexpected records: %v", seen)
	}
	if report.Total != 3 || report.Parsed != 1 || report.Rejected != 2 {
		t.Fatalf("unexpected report: %+v", report)
	}
	if lineRejects != 2 {
		t.Fatalf("line rejects = %d, want 2", lineRejects)
	}
}
