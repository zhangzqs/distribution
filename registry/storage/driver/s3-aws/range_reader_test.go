package s3

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/s3"
)

type rangeServer struct {
	payload   []byte
	chunkSize int64
	offset    int64

	mu           sync.Mutex
	inFlight     int
	maxInFlight  int
	requests     atomic.Int64
	contentRange bool
	failStart    int64
	delays       map[int64]time.Duration
}

func (s *rangeServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.requests.Add(1)
	start, end, err := parseHTTPRange(r.Header.Get("Range"), int64(len(s.payload)))
	if err != nil {
		http.Error(w, err.Error(), http.StatusRequestedRangeNotSatisfiable)
		return
	}
	if s.failStart >= 0 && start == s.failStart {
		http.Error(w, "range failed", http.StatusInternalServerError)
		return
	}

	s.mu.Lock()
	s.inFlight++
	s.maxInFlight = max(s.maxInFlight, s.inFlight)
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.inFlight--
		s.mu.Unlock()
	}()

	body := s.payload[start : end+1]
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.Header().Set("ETag", `"range-etag"`)
	if s.contentRange {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(s.payload)))
		w.WriteHeader(http.StatusPartialContent)
	} else {
		w.WriteHeader(http.StatusOK)
	}
	if flusher, ok := w.(http.Flusher); ok {
		flusher.Flush()
	}

	if delay := s.delays[(start-s.offset)/s.chunkSize]; delay > 0 {
		time.Sleep(delay)
	}
	_, _ = w.Write(body)
}

func (s *rangeServer) stats() (requests, maxInFlight, inFlight int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return int(s.requests.Load()), s.maxInFlight, s.inFlight
}

func parseHTTPRange(value string, size int64) (start, end int64, err error) {
	span, ok := strings.CutPrefix(value, "bytes=")
	if !ok {
		return 0, 0, fmt.Errorf("unsupported range %q", value)
	}
	first, last, ok := strings.Cut(span, "-")
	if !ok {
		return 0, 0, fmt.Errorf("unsupported range %q", value)
	}
	start, err = strconv.ParseInt(first, 10, 64)
	if err != nil || start < 0 || start >= size {
		return 0, 0, fmt.Errorf("unsupported range %q", value)
	}
	if last == "" {
		return start, size - 1, nil
	}
	end, err = strconv.ParseInt(last, 10, 64)
	if err != nil || end < start {
		return 0, 0, fmt.Errorf("unsupported range %q", value)
	}
	return start, min(end, size-1), nil
}

func newRangeTestDriver(t *testing.T, server *rangeServer, concurrency int) *driver {
	t.Helper()
	httpServer := httptest.NewServer(server)
	t.Cleanup(httpServer.Close)

	client := s3.New(session.Must(session.NewSession(&aws.Config{
		Credentials:      credentials.NewStaticCredentials("key", "secret", ""),
		Endpoint:         aws.String(httpServer.URL),
		Region:           aws.String("us-east-1"),
		S3ForcePathStyle: aws.Bool(true),
		MaxRetries:       aws.Int(0),
	})))
	return &driver{
		S3:                         client,
		Bucket:                     "bucket",
		ReadRangeChunkSize:         server.chunkSize,
		ReadRangeConcurrency:       concurrency,
		RootDirectory:              "registry",
		MultipartUploadConcurrency: 1,
	}
}

func testPayload(size int) []byte {
	payload := make([]byte, size)
	for i := range payload {
		payload[i] = byte(i % 251)
	}
	return payload
}

func TestRangeReaderConcurrentRangeRequests(t *testing.T) {
	const (
		chunkSize   = 8
		concurrency = 4
		offset      = 3
	)
	server := &rangeServer{
		payload:      testPayload(10*chunkSize + 5),
		chunkSize:    chunkSize,
		offset:       offset,
		contentRange: true,
		delays: map[int64]time.Duration{
			0: 40 * time.Millisecond,
			1: 50 * time.Millisecond,
			2: 5 * time.Millisecond,
		},
	}
	drv := newRangeTestDriver(t, server, concurrency)

	reader, err := drv.Reader(t.Context(), "/blob", offset)
	if err != nil {
		t.Fatalf("Reader() error: %v", err)
	}
	defer reader.Close()

	got, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("ReadAll() error: %v", err)
	}
	if !bytes.Equal(got, server.payload[offset:]) {
		t.Fatalf("data mismatch: got %d bytes, want %d", len(got), len(server.payload)-offset)
	}

	requests, maxInFlight, _ := server.stats()
	wantRequests := (len(server.payload) - offset + chunkSize - 1) / chunkSize
	if requests != wantRequests {
		t.Errorf("range requests = %d, want %d", requests, wantRequests)
	}
	if maxInFlight < 2 || maxInFlight > concurrency {
		t.Errorf("concurrent requests = %d, want between 2 and %d", maxInFlight, concurrency)
	}
}

func TestRangeReaderBoundsPrefetch(t *testing.T) {
	const (
		chunkSize   = 8
		concurrency = 4
	)
	server := &rangeServer{
		payload:      testPayload(100 * chunkSize),
		chunkSize:    chunkSize,
		contentRange: true,
		failStart:    -1,
	}
	drv := newRangeTestDriver(t, server, concurrency)

	reader, err := drv.Reader(t.Context(), "/blob", 0)
	if err != nil {
		t.Fatalf("Reader() error: %v", err)
	}
	time.Sleep(100 * time.Millisecond)

	requests, maxInFlight, _ := server.stats()
	if requests != concurrency {
		t.Errorf("range requests before reading = %d, want %d", requests, concurrency)
	}
	if maxInFlight > concurrency {
		t.Errorf("max in-flight requests = %d, want at most %d", maxInFlight, concurrency)
	}
	if err := reader.Close(); err != nil {
		t.Fatalf("Close() error: %v", err)
	}
	_, _, inFlight := server.stats()
	if inFlight != 0 {
		t.Errorf("in-flight requests after Close = %d, want 0", inFlight)
	}
}

func TestRangeReaderFallsBackWithoutContentRange(t *testing.T) {
	const (
		chunkSize   = 8
		concurrency = 4
		offset      = 5
	)
	server := &rangeServer{
		payload:      testPayload(40),
		chunkSize:    chunkSize,
		offset:       offset,
		contentRange: false,
	}
	drv := newRangeTestDriver(t, server, concurrency)

	reader, err := drv.Reader(t.Context(), "/blob", offset)
	if err != nil {
		t.Fatalf("Reader() error: %v", err)
	}
	defer reader.Close()

	got, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("ReadAll() error: %v", err)
	}
	if !bytes.Equal(got, server.payload[offset:]) {
		t.Fatalf("fallback data mismatch")
	}
	if requests, _, _ := server.stats(); requests != 2 {
		t.Errorf("requests = %d, want 2 (range probe + single-stream fallback)", requests)
	}
}

func TestRangeReaderChunkFailure(t *testing.T) {
	const (
		chunkSize   = 8
		concurrency = 4
	)
	server := &rangeServer{
		payload:      testPayload(10 * chunkSize),
		chunkSize:    chunkSize,
		contentRange: true,
		failStart:    chunkSize,
	}
	drv := newRangeTestDriver(t, server, concurrency)

	reader, err := drv.Reader(t.Context(), "/blob", 0)
	if err != nil {
		t.Fatalf("Reader() error: %v", err)
	}
	defer reader.Close()

	if _, err := io.ReadAll(reader); err == nil {
		t.Fatal("ReadAll() succeeded, want an error from the failed range")
	}
}

func TestReadRangeParameters(t *testing.T) {
	t.Run("configured", func(t *testing.T) {
		drv, err := FromParameters(t.Context(), map[string]any{
			"region":               "us-east-1",
			"bucket":               "bucket",
			"readrangechunksize":   8388608,
			"readrangeconcurrency": 4,
		})
		if err != nil {
			t.Fatalf("FromParameters() error: %v", err)
		}
		s3drv := drv.baseEmbed.Base.StorageDriver.(*driver)
		if s3drv.ReadRangeChunkSize != 8388608 || s3drv.ReadRangeConcurrency != 4 {
			t.Errorf("read range parameters = %d/%d, want 8388608/4", s3drv.ReadRangeChunkSize, s3drv.ReadRangeConcurrency)
		}
	})

	t.Run("defaults", func(t *testing.T) {
		drv, err := FromParameters(t.Context(), map[string]any{
			"region": "us-east-1",
			"bucket": "bucket",
		})
		if err != nil {
			t.Fatalf("FromParameters() error: %v", err)
		}
		s3drv := drv.baseEmbed.Base.StorageDriver.(*driver)
		if s3drv.ReadRangeChunkSize != defaultReadRangeChunkSize || s3drv.ReadRangeConcurrency != defaultReadRangeConcurrency {
			t.Errorf("read range defaults = %d/%d, want %d/%d",
				s3drv.ReadRangeChunkSize,
				s3drv.ReadRangeConcurrency,
				defaultReadRangeChunkSize,
				defaultReadRangeConcurrency,
			)
		}
	})

	for name, params := range map[string]map[string]any{
		"concurrency below one": {
			"region":               "us-east-1",
			"bucket":               "bucket",
			"readrangeconcurrency": 0,
		},
		"chunk below minimum": {
			"region":             "us-east-1",
			"bucket":             "bucket",
			"readrangechunksize": minReadRangeChunkSize - 1,
		},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := FromParameters(t.Context(), params); err == nil {
				t.Fatal("FromParameters() succeeded, want parameter validation error")
			}
		})
	}
}
