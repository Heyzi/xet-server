package s3store

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"github.com/guilt/xet-server/internal/sigv4"
	"github.com/guilt/xet-server/internal/storage"
)

// A transport can still be reading a PUT body after an early error response.
// Detach the slice before the producer reuses it, including on cancellation.
type partReader struct {
	mu   sync.Mutex
	data []byte
}

func (p *partReader) Read(dst []byte) (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.data) == 0 {
		return 0, io.EOF
	}
	n := copy(dst, p.data)
	p.data = p.data[n:]
	return n, nil
}
func (p *partReader) detach() {
	p.mu.Lock()
	p.data = nil
	p.mu.Unlock()
}

const partSize = 8 << 20

type completedPart struct {
	Number int `xml:"PartNumber"`
	ETag   string
}

type completion struct {
	XMLName xml.Name        `xml:"CompleteMultipartUpload"`
	Parts   []completedPart `xml:"Part"`
}

// PutDownload publishes a complete file only after checking its size and SHA-256.
// Large files without an upstream digest need an independent key before part one.
func (s *Store) PutDownload(ctx context.Context, r io.Reader, size int64, expected string) (key, digest string, total int64, err error) {
	return s.putDownload(ctx, r, size, expected, false)
}

// PutDownloadUnchecked skips HEAD only for the digest just checked by the caller.
func (s *Store) PutDownloadUnchecked(ctx context.Context, r io.Reader, size int64, expected string) (string, string, int64, error) {
	return s.putDownload(ctx, r, size, expected, true)
}

var partBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, partSize)
		return &b
	},
}

func takePart(n int64) []byte {
	if n == partSize {
		return *partBufPool.Get().(*[]byte)
	}
	return make([]byte, n)
}
func freePart(b []byte) {
	if cap(b) == partSize {
		b = b[:partSize]
		partBufPool.Put(&b)
	}
}

func (s *Store) putDownload(ctx context.Context, r io.Reader, size int64, expected string, checked bool) (key, digest string, total int64, err error) {
	start := time.Now()
	defer func() { s.observe("download_fill", start, err) }()
	chunk := max(int64(partSize), size/10000+1)
	if chunk > 512<<20 {
		return "", "", 0, errors.New("download too large")
	}
	if size >= 0 && size < chunk {
		chunk = size + 1
	}
	buf := takePart(chunk)
	defer func() { freePart(buf) }()
	h := sha256.New()
	var uploadID string
	var parts completion
	defer func() {
		if uploadID != "" {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			defer cancel()
			_, abortErr := s.multipart(cleanup, "DELETE", key, url.Values{"uploadId": {uploadID}}, nil, nil)
			err = errors.Join(err, abortErr)
		}
	}()
	// One PUT overlaps the next read. Join it before reusing its buffer or aborting.
	type result struct {
		etag string
		err  error
	}
	var pending chan result
	var other []byte
	wait := func() error {
		if pending == nil {
			return nil
		}
		res := <-pending
		pending = nil
		if res.err != nil {
			return res.err
		}
		if res.etag == "" {
			return errors.New("missing part ETag")
		}
		parts.Parts = append(parts.Parts, completedPart{len(parts.Parts) + 1, res.etag})
		return nil
	}
	defer func() {
		if pending != nil {
			err = errors.Join(err, wait())
		}
		freePart(other)
	}()
	for {
		// Keep an upstream ErrUnexpectedEOF distinct from a short final part.
		n, readErr := 0, error(nil)
		for n < len(buf) && readErr == nil {
			var count int
			count, readErr = r.Read(buf[n:])
			n += count
		}
		if readErr != nil && readErr != io.EOF {
			err = readErr
			return
		}
		total += int64(n)
		if size >= 0 && total > size {
			err = storage.ErrSizeMismatch
			return
		}
		h.Write(buf[:n])
		if err = wait(); err != nil {
			return
		}
		if readErr != nil {
			if size >= 0 && total != size {
				err = storage.ErrSizeMismatch
				return
			}
			digest = hex.EncodeToString(h.Sum(nil))
			if expected != "" && digest != expected {
				err = storage.ErrContentMismatch
				return
			}
			if uploadID == "" {
				key = "blob-" + digest
				put := s.Put
				if checked && digest == expected {
					put = s.PutUnchecked
				}
				body := &partReader{data: buf[:n]}
				_, err = put(ctx, key, body, total)
				body.detach()
				return
			}
		}
		if uploadID == "" {
			key = "blob-" + expected
			if expected == "" {
				key = "stream-" + rand.Text()
			}
			var init struct {
				ID string `xml:"UploadId"`
			}
			_, err = s.multipart(ctx, "POST", key, url.Values{"uploads": {""}}, nil, &init)
			if err != nil {
				return
			}
			if init.ID == "" {
				err = errors.New("empty multipart upload ID")
				return
			}
			uploadID = init.ID
		}
		if n > 0 {
			number := len(parts.Parts) + 1
			if number > 10000 {
				err = errors.New("too many upload parts")
				return
			}
			q := url.Values{"uploadId": {uploadID}, "partNumber": {strconv.Itoa(number)}}
			ch := make(chan result, 1)
			pending = ch
			go func(data []byte, object string) {
				etag, putErr := s.multipart(ctx, "PUT", object, q, data, nil)
				ch <- result{etag, putErr}
			}(buf[:n], key)
			if other == nil && readErr == nil {
				other = takePart(chunk)
			}
			buf, other = other, buf
		}
		if readErr != nil {
			break
		}
	}
	if err = wait(); err != nil {
		return
	}
	data, err := xml.Marshal(parts)
	if err != nil {
		return
	}
	// S3 may return an Error document with HTTP 200.
	var completed struct {
		XMLName xml.Name `xml:"CompleteMultipartUploadResult"`
	}
	_, err = s.multipart(ctx, "POST", key, url.Values{"uploadId": {uploadID}}, data, &completed)
	if err == nil {
		uploadID = ""
	}
	return
}

func (s *Store) multipart(ctx context.Context, method, key string, q url.Values, data []byte, out any) (string, error) {
	var body io.Reader = bytes.NewReader(data)
	if method == "PUT" {
		part := &partReader{data: data}
		defer part.detach()
		body = part
	}
	req, err := http.NewRequestWithContext(ctx, method, s.objectURL(key)+"?"+q.Encode(), body)
	if err != nil {
		return "", err
	}
	req.ContentLength = int64(len(data))
	if method == "POST" && len(data) > 0 {
		req.Header.Set("Content-Type", "application/xml")
	}
	resp, err := s.do(req, sigv4.UnsignedPayload)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
		if len(msg) > 0 {
			return "", fmt.Errorf("multipart %s: %s: %s", method, resp.Status, msg)
		}
		return "", fmt.Errorf("multipart %s: %s", method, resp.Status)
	}
	if out != nil {
		err = xml.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(out)
	} else {
		_, err = io.Copy(io.Discard, resp.Body)
	}
	return resp.Header.Get("ETag"), err
}
