// Package ingest validates bulk NDJSON order drops and writes them to DynamoDB in
// batches. It is invoked by an S3 ObjectCreated event.
package ingest

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
	"strings"
)

// Reader limits bound how much a single object can push into memory.
const (
	MaxRecordBytes = 64 * 1024
	MaxRecords     = 1_000_000
)

// ParseReport accumulates streaming parse outcomes.
type ParseReport struct {
	Total    int
	Parsed   int
	Rejected int
}

// CountReject tallies one refused line.
func (r *ParseReport) CountReject() { r.Rejected++ }

// IterRecords streams JSON objects from r. A malformed line is handed to
// onReject and skipped; yield returns false to stop early (for example on a
// write failure). Passing a nil onReject only counts the rejections.
func IterRecords(reader io.Reader, report *ParseReport, onReject func(line int, reason string), yield func(map[string]any) bool) {
	buffered := bufio.NewReaderSize(reader, MaxRecordBytes)
	reject := func(line int, reason string) {
		report.CountReject()
		if onReject != nil {
			onReject(line, reason)
		}
	}

	lineNo := 0
	for {
		line, err := buffered.ReadString('\n')
		if len(line) > 0 {
			lineNo++
			if lineNo > MaxRecords {
				reject(lineNo, "record limit exceeded")
				return
			}
			if strings.TrimSpace(line) == "" {
				if err != nil {
					return
				}
				continue
			}
			report.Total++
			if len(line) > MaxRecordBytes {
				reject(lineNo, "record exceeds size limit")
			} else {
				var decoded any
				if jsonErr := json.Unmarshal([]byte(line), &decoded); jsonErr != nil {
					reject(lineNo, "invalid json: "+jsonErr.Error())
				} else if record, ok := decoded.(map[string]any); !ok {
					reject(lineNo, "record must be a JSON object")
				} else {
					report.Parsed++
					if !yield(record) {
						return
					}
				}
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return
			}
			reject(lineNo+1, "read error: "+err.Error())
			return
		}
	}
}
