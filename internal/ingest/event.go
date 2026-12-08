package ingest

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
)

// Event is the slice of an S3 ObjectCreated notification this handler acts on.
// Only the bucket, key and ETag matter, so the rest of the payload is ignored
// instead of decoded into a wide map.
type Event struct {
	Records []EventRecord `json:"Records"`
}

// EventRecord is one delivered object.
type EventRecord struct {
	S3 S3Entity `json:"s3"`
}

// S3Entity carries the bucket and object of a record.
type S3Entity struct {
	Bucket struct {
		Name string `json:"name"`
	} `json:"bucket"`
	Object struct {
		Key  string `json:"key"`
		ETag string `json:"eTag"`
	} `json:"object"`
}

// ParseEvent decodes a notification body.
func ParseEvent(body []byte) (Event, error) {
	var event Event
	if err := json.Unmarshal(body, &event); err != nil {
		return Event{}, fmt.Errorf("decode s3 event: %w", err)
	}
	if len(event.Records) == 0 {
		return Event{}, errors.New("s3 event has no records")
	}
	return event, nil
}

// Target is the object a record points at, with the key already unescaped.
type Target struct {
	Bucket string
	Key    string
	ETag   string
}

// Targets resolves every record into a write target. A record with no bucket or
// key is rejected rather than silently skipped.
func (e Event) Targets() ([]Target, error) {
	targets := make([]Target, 0, len(e.Records))
	for index, record := range e.Records {
		bucket := record.S3.Bucket.Name
		key := record.S3.Object.Key
		if bucket == "" || key == "" {
			return nil, fmt.Errorf("record %d is missing bucket or key", index)
		}
		unescaped, err := url.QueryUnescape(key)
		if err != nil {
			unescaped = key
		}
		targets = append(targets, Target{
			Bucket: bucket,
			Key:    unescaped,
			ETag:   trimETag(record.S3.Object.ETag),
		})
	}
	return targets, nil
}

func trimETag(etag string) string {
	if len(etag) >= 2 && etag[0] == '"' && etag[len(etag)-1] == '"' {
		return etag[1 : len(etag)-1]
	}
	return etag
}
