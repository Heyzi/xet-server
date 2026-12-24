package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/guilt/xet-server/internal/sigv4"
	"github.com/guilt/xet-server/internal/storage"
	"github.com/guilt/xet-server/internal/storage/fsstore"
	"github.com/guilt/xet-server/internal/storage/s3store"
)

func readyHandler(ctx context.Context) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if ctx.Err() != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}
}

func startSnapshotLoop(ctx context.Context, interval time.Duration, s *s3store.Store, targets []snapshotTarget) *sync.WaitGroup {
	var wg sync.WaitGroup
	if interval <= 0 {
		return &wg
	}
	wg.Go(func() {
		timer := time.NewTimer(interval)
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
				saveSnapshots(ctx, s, targets)
				timer.Reset(interval)
			}
		}
	})
	return &wg
}

func flushSnapshotsOnShutdown(loop *sync.WaitGroup, s *s3store.Store, targets []snapshotTarget) {
	loop.Wait()
	finalCtx, finalCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer finalCancel()
	saveSnapshots(finalCtx, s, targets)
}

type httpStatusError struct {
	op     string
	key    string
	status int
	detail string
}

func (e httpStatusError) Error() string {
	return fmt.Sprintf("%s %s: unexpected status %d: %s", e.op, e.key, e.status, e.detail)
}

func isRetryableStatus(code int) bool {
	return code < 400 || code >= 500 || code == http.StatusRequestTimeout || code == http.StatusTooManyRequests
}

func isRetryableSnapshotError(err error) bool {
	var statusErr httpStatusError
	if errors.As(err, &statusErr) {
		return isRetryableStatus(statusErr.status)
	}
	// s3store.Get formats unexpected responses as "...: unexpected status 403 Forbidden: ...".
	if _, after, ok := strings.Cut(err.Error(), "unexpected status "); ok && len(after) >= 3 {
		if code, convErr := strconv.Atoi(after[:3]); convErr == nil {
			return isRetryableStatus(code)
		}
	}
	return true
}

var (
	uploadedSnapshotHashesMu sync.Mutex
	uploadedSnapshotHashes   = make(map[string][sha256.Size]byte)
)

func newXorbStore(dataDir string) (storage.Store, *s3store.Store, error) {
	bucket := strings.TrimSpace(os.Getenv("S3_BUCKET"))
	if bucket == "" {
		slog.Info("xorb store initialized", "backend", "fs", "path", dataDir+"/xorbs")
		fs, err := fsstore.New(dataDir + "/xorbs")
		return fs, nil, err
	}
	endpoint := strings.TrimSpace(os.Getenv("S3_ENDPOINT"))
	region := strings.TrimSpace(os.Getenv("S3_REGION"))
	accessKey := strings.TrimSpace(os.Getenv("S3_ACCESS_KEY_ID"))
	secretKey := strings.TrimSpace(os.Getenv("S3_SECRET_ACCESS_KEY"))
	prefix := strings.TrimSpace(os.Getenv("S3_PREFIX"))
	if endpoint == "" || region == "" || accessKey == "" || secretKey == "" {
		return nil, nil, fmt.Errorf("S3_BUCKET is set, but one of S3_ENDPOINT, S3_REGION, S3_ACCESS_KEY_ID, S3_SECRET_ACCESS_KEY is empty")
	}
	if prefix != "" && !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}
	snapPrefix := strings.TrimSpace(os.Getenv("S3_SNAPSHOT_PREFIX"))
	if snapPrefix == "" {
		snapPrefix = prefix + "snapshots/"
	} else if !strings.HasSuffix(snapPrefix, "/") {
		snapPrefix += "/"
	}
	virtualHost := parseBoolEnv("S3_VIRTUAL_HOST")
	slog.Info("xorb store initialized", "backend", "s3", "endpoint", endpoint, "bucket", bucket, "prefix", prefix, "snapshotPrefix", snapPrefix, "region", region, "virtualHost", virtualHost)
	xorbs := s3store.New(endpoint, bucket, prefix, accessKey, secretKey, region)
	snaps := s3store.New(endpoint, bucket, snapPrefix, accessKey, secretKey, region)
	xorbs.VirtualHost = virtualHost
	snaps.VirtualHost = virtualHost
	xorbs.Observe = proxyMetrics.recordS3
	snaps.Observe = proxyMetrics.recordS3
	proxyMetrics.s3Enabled.Store(true)
	return xorbs, snaps, nil
}

func parseBoolEnv(name string) bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(name))) {
	case "1", "true", "yes":
		return true
	default:
		return false
	}
}

func s3ObjectURL(s *s3store.Store, key string) string {
	if s.VirtualHost {
		if scheme, rest, ok := strings.Cut(s.Endpoint, "://"); ok {
			return fmt.Sprintf("%s://%s.%s/%s%s", scheme, s.Bucket, rest, s.Prefix, key)
		}
		return fmt.Sprintf("%s.%s/%s%s", s.Bucket, s.Endpoint, s.Prefix, key)
	}
	return fmt.Sprintf("%s/%s/%s%s", s.Endpoint, s.Bucket, s.Prefix, key)
}

func restoreSnapshots(ctx context.Context, s *s3store.Store, paths ...string) error {
	errs := make([]error, len(paths))
	var wg sync.WaitGroup
	for i, path := range paths {
		wg.Go(func() {
			errs[i] = retrySnapshot(ctx, "get", func(attempt context.Context) error {
				return downloadSnapshotFromS3(attempt, s, filepath.Base(path), path)
			})
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}

func saveSnapshots(ctx context.Context, s *s3store.Store, targets []snapshotTarget) bool {
	var failed atomic.Bool
	// Serialize local snapshots sequentially to limit peak RAM during json.Marshal.
	type preparedTarget struct {
		target snapshotTarget
		start  time.Time
		size   int64
	}
	ready := make([]preparedTarget, 0, len(targets))
	for _, target := range targets {
		start := time.Now()
		if dc, ok := target.snapshotter.(interface{ IsDirty() bool }); ok && !dc.IsDirty() {
			if _, err := os.Stat(target.path); err == nil {
				proxyMetrics.recordSnapshot(target.name, "skipped", -1, time.Since(start))
				proxyMetrics.snapshotDirtySkipped.Add(1)
				slog.Debug("snapshot clean, skipping marshal", "server", target.name)
				continue
			}
		}
		if err := target.Snapshot(target.path); err != nil {
			failed.Store(true)
			proxyMetrics.recordSnapshot(target.name, "error", -1, time.Since(start))
			slog.Error("snapshot failed", "server", target.name, "error", err)
			continue
		}
		var size int64 = -1
		if fi, err := os.Stat(target.path); err == nil {
			size = fi.Size()
		}
		ready = append(ready, preparedTarget{target: target, start: start, size: size})
	}
	if s == nil {
		for _, pt := range ready {
			proxyMetrics.recordSnapshot(pt.target.name, "ok", pt.size, time.Since(pt.start))
		}
		ok := !failed.Load()
		proxyMetrics.snapshotCycleOK.Store(ok)
		proxyMetrics.snapshotCycleTS.Store(time.Now().Unix())
		return ok
	}
	var wg sync.WaitGroup
	for _, pt := range ready {
		wg.Go(func() {
			skipped, err := uploadSnapshotIfChanged(ctx, s, pt.target.path)
			if err != nil {
				failed.Store(true)
				proxyMetrics.recordSnapshot(pt.target.name, "error", pt.size, time.Since(pt.start))
				slog.Error("snapshot upload failed", "server", pt.target.name, "error", err)
				return
			}
			res := "ok"
			if skipped {
				res = "skipped"
			}
			proxyMetrics.recordSnapshot(pt.target.name, res, pt.size, time.Since(pt.start))
		})
	}
	wg.Wait()
	ok := !failed.Load()
	proxyMetrics.snapshotCycleOK.Store(ok)
	proxyMetrics.snapshotCycleTS.Store(time.Now().Unix())
	return ok
}

func retrySnapshot(ctx context.Context, opName string, op func(context.Context) error) error {
	for i := 0; ; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		attempt, cancel := context.WithTimeout(ctx, 60*time.Second)
		err := op(attempt)
		cancel()
		if err == nil || i == 2 || !isRetryableSnapshotError(err) {
			return err
		}
		if opName == "get" {
			proxyMetrics.snapshotGetRetry.Add(1)
		} else {
			proxyMetrics.snapshotPutRetry.Add(1)
		}
		slog.Warn("retrying snapshot transfer", "op", opName, "error", err)
		timer := time.NewTimer(time.Second << i)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func downloadSnapshotFromS3(ctx context.Context, s *s3store.Store, key, dstPath string) error {
	rc, err := s.Get(ctx, key)
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			if err := os.Remove(dstPath); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
			slog.Info("snapshot not found in S3, starting fresh", "key", key)
			return nil
		}
		return err
	}
	defer rc.Close()

	tmpPath := dstPath + ".tmp"
	f, err := os.Create(tmpPath)
	if err != nil {
		return err
	}
	if _, err := io.Copy(f, rc); err != nil {
		f.Close()
		os.Remove(tmpPath)
		return err
	}
	if err := f.Close(); err != nil {
		os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, dstPath); err != nil {
		os.Remove(tmpPath)
		return err
	}
	slog.Info("snapshot loaded from S3", "key", key, "path", dstPath)
	return nil
}

func fileSHA256(path string) ([sha256.Size]byte, error) {
	var sum [sha256.Size]byte
	f, err := os.Open(path)
	if err != nil {
		return sum, err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return sum, err
	}
	copy(sum[:], h.Sum(nil))
	return sum, nil
}

func uploadSnapshotIfChanged(ctx context.Context, s *s3store.Store, path string) (bool, error) {
	sum, err := fileSHA256(path)
	if err != nil {
		return false, err
	}
	uploadedSnapshotHashesMu.Lock()
	prev, ok := uploadedSnapshotHashes[path]
	uploadedSnapshotHashesMu.Unlock()
	if ok && prev == sum {
		slog.Debug("snapshot unchanged, skipping S3 upload", "path", path)
		return true, nil
	}
	if err := retrySnapshot(ctx, "put", func(attempt context.Context) error {
		return uploadSnapshotToS3(attempt, s, filepath.Base(path), path)
	}); err != nil {
		return false, err
	}
	uploadedSnapshotHashesMu.Lock()
	uploadedSnapshotHashes[path] = sum
	uploadedSnapshotHashesMu.Unlock()
	return false, nil
}

// uploadSnapshotToS3 performs a direct SigV4 PUT so existing snapshot keys are
// atomically overwritten (s3store.Put skips writes when the key already exists).
func uploadSnapshotToS3(ctx context.Context, s *s3store.Store, key, srcPath string) error {
	f, err := os.Open(srcPath)
	if err != nil {
		return err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return err
	}
	urlStr := s3ObjectURL(s, key)
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, urlStr, f)
	if err != nil {
		return err
	}
	req.ContentLength = fi.Size()
	req.Header.Set("Content-Type", "application/json")
	s.Signer.SignRequest(req, sigv4.UnsignedPayload, s.Now())
	resp, err := s.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusNoContent {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return httpStatusError{op: "PUT snapshot", key: key, status: resp.StatusCode, detail: string(body)}
	}
	io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	slog.Debug("snapshot uploaded to S3", "key", key, "bytes", fi.Size())
	return nil
}
