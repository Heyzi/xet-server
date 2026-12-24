// Package s3store implements storage.Store against any S3-compatible HTTP
// API (AWS S3, MinIO, etc.) using hand-rolled SigV4 request signing
// (internal/sigv4) instead of a third-party SDK. Uses path-style addressing
// (http://endpoint/bucket/key), which both MinIO and AWS S3 support.
//
// Currently library-only: neither cmd/xetd nor cmd/xet-proxyd exposes a
// flag to select this backend over internal/storage/fsstore (both
// binaries construct an fsstore.Store directly) - a caller wanting S3
// storage today has to build their own main package around this
// package. See its own tests (this package's live-MinIO test) for a
// working usage example.
package s3store

import (
	"context"
	"crypto/tls"
	"encoding/xml"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/guilt/xet-server/internal/sigv4"
	"github.com/guilt/xet-server/internal/storage"
)

var (
	_ storage.Store        = (*Store)(nil)
	_ storage.URLPresigner = (*Store)(nil)
	_ storage.Deleter      = (*Store)(nil)
	_ storage.Sizer        = (*Store)(nil)
)

// defaultHTTPClient bounds connect/TLS-handshake/response-header latency
// (10s each) without a blanket request Timeout - a large xorb GET/PUT
// can legitimately take longer than any single one of these phases
// without being unhealthy. HTTP/2 is explicitly disabled so concurrent
// GET/PUT/Range requests spread across distinct TCP connections instead
// of multiplexing onto a single TCP/HTTP2 flow-control window.
var defaultHTTPClient = &http.Client{
	Transport: &http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   10 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     false,
		TLSNextProto:          make(map[string]func(string, *tls.Conn) http.RoundTripper),
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: 10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		MaxIdleConns:          256,
		MaxIdleConnsPerHost:   128,
		MaxConnsPerHost:       128,
		IdleConnTimeout:       90 * time.Second,
		ReadBufferSize:        128 * 1024,
		WriteBufferSize:       128 * 1024,
	},
}

// OpObserver, if set on Store, is called after each S3 HTTP operation
// completes with the operation name ("head", "get", "get_range", "put",
// "delete", "list"), its duration, and any error.
type OpObserver func(op string, dur time.Duration, err error)

type Store struct {
	Endpoint    string // e.g. "http://localhost:9000", no trailing slash
	Bucket      string
	Prefix      string // optional key prefix, e.g. "chunks/"
	Signer      *sigv4.Signer
	HTTP        *http.Client
	Now         func() time.Time // overridable for tests; defaults to time.Now
	VirtualHost bool             // use bucket.endpoint/key addressing (required by Cloud.ru OBS)
	Observe     OpObserver       // optional metrics hook
}

func New(endpoint, bucket, prefix, accessKey, secretKey, region string) *Store {
	httpCopy := *defaultHTTPClient
	return &Store{
		Endpoint: strings.TrimSuffix(endpoint, "/"),
		Bucket:   bucket,
		Prefix:   prefix,
		Signer:   sigv4.New(accessKey, secretKey, region, "s3"),
		HTTP:     &httpCopy,
		Now:      time.Now,
	}
}

func (s *Store) bucketURL() string {
	if s.VirtualHost {
		if scheme, rest, ok := strings.Cut(s.Endpoint, "://"); ok {
			return fmt.Sprintf("%s://%s.%s", scheme, s.Bucket, rest)
		}
		return fmt.Sprintf("%s.%s", s.Bucket, s.Endpoint)
	}
	return fmt.Sprintf("%s/%s", s.Endpoint, s.Bucket)
}

func (s *Store) ObjectURL(key string) string { return s.objectURL(key) }

func (s *Store) objectURL(key string) string {
	return fmt.Sprintf("%s/%s%s", s.bucketURL(), s.Prefix, key)
}

func (s *Store) do(req *http.Request, payloadHash string) (*http.Response, error) {
	s.Signer.SignRequest(req, payloadHash, s.Now())
	return s.HTTP.Do(req)
}

func (s *Store) observe(op string, start time.Time, err error) {
	if s.Observe != nil {
		s.Observe(op, time.Since(start), err)
	}
}

func (s *Store) Has(ctx context.Context, key string) (bool, error) {
	start := time.Now()
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, s.objectURL(key), nil)
	if err != nil {
		s.observe("head", start, err)
		return false, err
	}
	resp, err := s.do(req, sigv4.UnsignedPayload)
	if err != nil {
		s.observe("head", start, err)
		return false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		s.observe("head", start, nil)
		return false, nil
	}
	if resp.StatusCode != http.StatusOK {
		err := fmt.Errorf("s3store: HEAD %s: unexpected status %s", key, resp.Status)
		s.observe("head", start, err)
		return false, err
	}
	s.observe("head", start, nil)
	return true, nil
}

// Put uploads size bytes from r under key if not already present. S3 has no
// native "create if absent" semantic, so this does a HEAD-then-PUT; a
// benign race (two callers uploading the identical bytes for the same
// content-addressed key concurrently) just means both write the same
// content and both report "written" - the CAS dedup logic that matters
// for cost/perf still works because the vast majority of calls hit an
// existing key on Has and skip the PUT entirely.
//
// The upload signs with sigv4.UnsignedPayload rather than a SHA-256 content
// hash: computing that hash would require buffering the full body before
// the request even starts, which defeats streaming a multi-GB xorb. S3 and
// MinIO both accept UNSIGNED-PAYLOAD for PUT; the object's own ETag/hash
// verification on the read side (this project's own chunk/xorb hashing)
// still catches corruption in transit.
//
// A failed or canceled PUT is not retried or cleaned up here - S3 has no
// partial-object visibility (a PUT either lands in full or the object
// doesn't exist), so unlike fsstore there is no staging file to remove; the
// caller can simply retry Put with a fresh reader.
func (s *Store) Put(ctx context.Context, key string, r io.Reader, size int64) (written bool, err error) {
	exists, err := s.Has(ctx, key)
	if err != nil {
		return false, err
	}
	if exists {
		io.Copy(io.Discard, io.LimitReader(r, size))
		return false, nil
	}

	return s.PutUnchecked(ctx, key, r, size)
}

// StatusError reports an unexpected HTTP status code from S3.
type StatusError struct {
	Op     string
	Key    string
	Status int
	Detail string
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("s3store: %s %s: unexpected status %d: %s", e.Op, e.Key, e.Status, e.Detail)
}

// PutUnchecked uploads size bytes from r under key without issuing a
// preceding HEAD check. Safe for content-addressed immutable blobs when
// the caller already checked its local index or wants to eliminate the
// extra round trip.
func (s *Store) PutUnchecked(ctx context.Context, key string, r io.Reader, size int64) (written bool, err error) {
	return s.PutUncheckedWithContentType(ctx, key, "application/octet-stream", r, size)
}

// PutUncheckedWithContentType uploads size bytes from r under key with an
// explicit Content-Type, overwriting any existing object and recording S3 metrics.
func (s *Store) PutUncheckedWithContentType(ctx context.Context, key, contentType string, r io.Reader, size int64) (written bool, err error) {
	start := time.Now()
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, s.objectURL(key), io.NopCloser(io.LimitReader(r, size)))
	if err != nil {
		s.observe("put", start, err)
		return false, err
	}
	req.ContentLength = size
	req.Header.Set("Content-Type", contentType)

	resp, err := s.do(req, sigv4.UnsignedPayload)
	if err != nil {
		s.observe("put", start, err)
		return false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusNoContent {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		err := &StatusError{Op: "PUT", Key: key, Status: resp.StatusCode, Detail: string(body)}
		s.observe("put", start, err)
		return false, err
	}
	s.observe("put", start, nil)
	return true, nil
}

func (s *Store) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	start := time.Now()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.objectURL(key), nil)
	if err != nil {
		s.observe("get", start, err)
		return nil, err
	}
	resp, err := s.do(req, sigv4.UnsignedPayload)
	if err != nil {
		s.observe("get", start, err)
		return nil, err
	}
	if resp.StatusCode == http.StatusNotFound {
		resp.Body.Close()
		s.observe("get", start, storage.ErrNotFound)
		return nil, storage.ErrNotFound
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		err := fmt.Errorf("s3store: GET %s: unexpected status %s: %s", key, resp.Status, body)
		s.observe("get", start, err)
		return nil, err
	}
	s.observe("get", start, nil)
	return resp.Body, nil
}

func (s *Store) GetRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	if offset < 0 || length <= 0 {
		return nil, storage.ErrSizeMismatch
	}
	start := time.Now()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.objectURL(key), nil)
	if err != nil {
		s.observe("get_range", start, err)
		return nil, err
	}
	// HTTP Range end is inclusive.
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", offset, offset+length-1))

	resp, err := s.do(req, sigv4.UnsignedPayload)
	if err != nil {
		s.observe("get_range", start, err)
		return nil, err
	}
	if resp.StatusCode == http.StatusNotFound {
		resp.Body.Close()
		s.observe("get_range", start, storage.ErrNotFound)
		return nil, storage.ErrNotFound
	}
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
		resp.Body.Close()
		err := fmt.Errorf("s3store: GET %s (range): unexpected status %s: %s", key, resp.Status, body)
		s.observe("get_range", start, err)
		return nil, err
	}
	s.observe("get_range", start, nil)
	return resp.Body, nil
}

// PresignGet implements storage.URLPresigner: returns a SigV4
// query-authenticated URL a client can GET directly against the S3/MinIO
// endpoint, bypassing our own server for the bytes themselves.
func (s *Store) PresignGet(_ context.Context, key string, expirySeconds int) (string, error) {
	return s.Signer.PresignURL(http.MethodGet, s.objectURL(key), expirySeconds, s.Now())
}

// EnsureBucket creates the bucket if it doesn't already exist. MinIO and S3
// both accept an empty-body PUT to the bucket root for this.
func (s *Store) EnsureBucket(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, s.bucketURL(), nil)
	if err != nil {
		return err
	}
	resp, err := s.do(req, sigv4.HashPayload(nil))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	// 200/409 (BucketAlreadyOwnedByYou / already exists) are both fine.
	if resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusConflict {
		return nil
	}
	body, _ := io.ReadAll(resp.Body)
	return fmt.Errorf("s3store: PUT bucket %s: unexpected status %s: %s", s.Bucket, resp.Status, body)
}

// Delete removes the object stored under key. Deleting an already-absent
// key is not an error - S3's DELETE already behaves this way natively
// (204 whether or not the key existed), matching the interface's
// idempotent-delete contract.
func (s *Store) Delete(ctx context.Context, key string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, s.objectURL(key), nil)
	if err != nil {
		return err
	}
	resp, err := s.do(req, sigv4.UnsignedPayload)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNoContent {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("s3store: DELETE %s: unexpected status %s: %s", key, resp.Status, body)
	}
	return nil
}

type listBucketResult struct {
	Contents              []struct{ Size int64 } `xml:"Contents"`
	IsTruncated           bool                   `xml:"IsTruncated"`
	NextContinuationToken string                 `xml:"NextContinuationToken"`
}

// TotalBytes sums the size of every object under this store's prefix via
// paginated ListObjectsV2 calls. Like fsstore's TotalBytes, this is meant
// for a slow poll (an eviction sweep), not a request hot path - each call
// is O(number of objects / 1000) round trips to the S3-compatible
// endpoint.
func (s *Store) TotalBytes(ctx context.Context) (int64, error) {
	var total int64
	var continuationToken string
	for {
		listURL := fmt.Sprintf("%s?list-type=2&prefix=%s", s.bucketURL(), url.QueryEscape(s.Prefix))
		if continuationToken != "" {
			listURL += "&continuation-token=" + url.QueryEscape(continuationToken)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, listURL, nil)
		if err != nil {
			return 0, err
		}
		resp, err := s.do(req, sigv4.UnsignedPayload)
		if err != nil {
			return 0, err
		}
		body, readErr := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return 0, fmt.Errorf("s3store: ListObjectsV2 %s: unexpected status %s: %s", s.Bucket, resp.Status, body)
		}
		if readErr != nil {
			return 0, readErr
		}

		var result listBucketResult
		if err := xml.Unmarshal(body, &result); err != nil {
			return 0, fmt.Errorf("s3store: parse ListObjectsV2 response: %w", err)
		}
		for _, obj := range result.Contents {
			total += obj.Size
		}
		if !result.IsTruncated {
			break
		}
		if result.NextContinuationToken == "" || result.NextContinuationToken == continuationToken {
			return 0, fmt.Errorf("s3store: ListObjectsV2 %s: truncated response with invalid continuation token", s.Bucket)
		}
		continuationToken = result.NextContinuationToken
	}
	return total, nil
}
