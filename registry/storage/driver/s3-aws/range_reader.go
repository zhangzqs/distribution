package s3

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"sync"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/awserr"
	"github.com/aws/aws-sdk-go/service/s3"
)

type rangeChunkResult struct {
	data []byte
	err  error
}

type rangeReader struct {
	ctx    context.Context
	cancel context.CancelFunc

	driver  *driver
	path    string
	key     string
	offset  int64
	chunk   int64
	size    int64
	chunks  int64
	next    int64
	index   int64
	current io.ReadCloser
	pending map[int64]chan rangeChunkResult
	fetches sync.WaitGroup
	err     error
	closed  bool
}

func (d *driver) newRangeReader(ctx context.Context, path string, offset int64) (io.ReadCloser, error) {
	key := d.s3Path(path)
	firstEnd := rangeEnd(offset, d.ReadRangeChunkSize)
	resp, err := d.S3.GetObjectWithContext(ctx, &s3.GetObjectInput{
		Bucket: aws.String(d.Bucket),
		Key:    aws.String(key),
		Range:  aws.String(rangeHeader(offset, firstEnd)),
	})
	if err != nil {
		if s3Err, ok := err.(awserr.Error); ok && s3Err.Code() == "InvalidRange" {
			return io.NopCloser(bytes.NewReader(nil)), nil
		}
		return nil, parseError(path, err)
	}

	start, end, size, ok := parseContentRange(aws.StringValue(resp.ContentRange))
	if !ok || start != offset {
		_ = resp.Body.Close()
		return d.openReader(ctx, path, offset)
	}
	if size <= offset {
		_ = resp.Body.Close()
		return io.NopCloser(bytes.NewReader(nil)), nil
	}
	if end+1 >= size {
		return resp.Body, nil
	}
	if end != firstEnd {
		_ = resp.Body.Close()
		return d.openReader(ctx, path, offset)
	}

	readCtx, cancel := context.WithCancel(ctx)
	remaining := size - offset
	reader := &rangeReader{
		ctx:     readCtx,
		cancel:  cancel,
		driver:  d,
		path:    path,
		key:     key,
		offset:  offset,
		chunk:   d.ReadRangeChunkSize,
		size:    size,
		chunks:  (remaining-1)/d.ReadRangeChunkSize + 1,
		next:    1,
		current: resp.Body,
		pending: make(map[int64]chan rangeChunkResult),
	}
	reader.prefetch()
	return reader, nil
}

func rangeEnd(offset, chunkSize int64) int64 {
	if offset > math.MaxInt64-chunkSize {
		return math.MaxInt64
	}
	return offset + chunkSize - 1
}

func rangeHeader(start, end int64) string {
	return "bytes=" + strconv.FormatInt(start, 10) + "-" + strconv.FormatInt(end, 10)
}

func parseContentRange(value string) (start, end, size int64, ok bool) {
	value, found := strings.CutPrefix(value, "bytes ")
	if !found {
		return 0, 0, 0, false
	}
	span, total, found := strings.Cut(value, "/")
	if !found || total == "*" {
		return 0, 0, 0, false
	}
	first, last, found := strings.Cut(span, "-")
	if !found {
		return 0, 0, 0, false
	}

	start, err := strconv.ParseInt(first, 10, 64)
	if err != nil || start < 0 {
		return 0, 0, 0, false
	}
	end, err = strconv.ParseInt(last, 10, 64)
	if err != nil || end < start {
		return 0, 0, 0, false
	}
	size, err = strconv.ParseInt(total, 10, 64)
	if err != nil || size <= end {
		return 0, 0, 0, false
	}
	return start, end, size, true
}

func (r *rangeReader) prefetch() {
	for r.next < r.chunks && len(r.pending) < r.driver.ReadRangeConcurrency-1 {
		r.fetch(r.next)
		r.next++
	}
}

func (r *rangeReader) fetch(index int64) {
	start := r.offset + index*r.chunk
	end := min(start+r.chunk-1, r.size-1)
	size := end - start + 1
	result := make(chan rangeChunkResult, 1)
	r.pending[index] = result

	r.fetches.Add(1)
	go func() {
		defer r.fetches.Done()

		resp, err := r.driver.S3.GetObjectWithContext(r.ctx, &s3.GetObjectInput{
			Bucket: aws.String(r.driver.Bucket),
			Key:    aws.String(r.key),
			Range:  aws.String(rangeHeader(start, end)),
		})
		if err != nil {
			result <- rangeChunkResult{err: parseError(r.path, err)}
			return
		}
		defer resp.Body.Close()

		data, err := io.ReadAll(io.LimitReader(resp.Body, size+1))
		if err != nil {
			result <- rangeChunkResult{err: err}
			return
		}
		if int64(len(data)) != size {
			result <- rangeChunkResult{err: fmt.Errorf("range response size %d, want %d", len(data), size)}
			return
		}
		result <- rangeChunkResult{data: data}
	}()
}

func (r *rangeReader) Read(p []byte) (int, error) {
	if r.err != nil {
		return 0, r.err
	}
	if r.closed {
		return 0, io.ErrClosedPipe
	}

	for {
		if r.current == nil {
			if err := r.openNext(); err != nil {
				if err == io.EOF {
					return 0, io.EOF
				}
				r.err = err
				return 0, err
			}
		}

		n, err := r.current.Read(p)
		if n > 0 {
			if err == io.EOF {
				r.finishCurrent()
				return n, nil
			}
			if err != nil {
				r.err = err
			}
			return n, err
		}
		if err == io.EOF {
			r.finishCurrent()
			continue
		}
		if err != nil {
			r.err = err
			return 0, err
		}
		return 0, nil
	}
}

func (r *rangeReader) openNext() error {
	if r.index >= r.chunks {
		return io.EOF
	}
	result, ok := r.pending[r.index]
	if !ok {
		return fmt.Errorf("missing prefetched range %d", r.index)
	}
	delete(r.pending, r.index)

	chunk := <-result
	if chunk.err != nil {
		return chunk.err
	}
	r.current = io.NopCloser(bytes.NewReader(chunk.data))
	r.prefetch()
	return nil
}

func (r *rangeReader) finishCurrent() {
	if r.current != nil {
		_ = r.current.Close()
		r.current = nil
	}
	r.index++
}

func (r *rangeReader) Close() error {
	if r.closed {
		return nil
	}
	r.closed = true
	r.cancel()

	var err error
	if r.current != nil {
		err = r.current.Close()
		r.current = nil
	}
	r.fetches.Wait()
	r.pending = nil
	return err
}
