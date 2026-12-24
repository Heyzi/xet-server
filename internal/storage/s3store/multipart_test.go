package s3store

import (
	"bytes"
	"crypto/sha256"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestMultipartDownload(t *testing.T) {
	data := bytes.Repeat([]byte("x"), partSize+73)
	digest := fmt.Sprintf("%x", sha256.Sum256(data))
	for _, name := range []string{"known", "unknown", "bad-hash", "bad-size", "completion-error", "part-error"} {
		t.Run(name, func(t *testing.T) {
			var aborted, complete atomic.Bool
			var parts atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") == "" {
					t.Error("unsigned request")
				}
				q := r.URL.Query()
				if q.Has("uploads") {
					io.WriteString(w, "<InitiateMultipartUploadResult><UploadId>a+b/1</UploadId></InitiateMultipartUploadResult>")
					return
				}
				if q.Get("uploadId") != "a+b/1" {
					t.Error("lost upload ID")
				}
				switch r.Method {
				case "PUT":
					if name == "part-error" {
						w.WriteHeader(503)
						return
					}
					i := parts.Add(1)
					n, err := io.Copy(io.Discard, r.Body)
					if err != nil || i == 1 && n != partSize || i == 2 && n != 73 || q.Get("partNumber") != fmt.Sprint(i) {
						t.Errorf("part %d: %d bytes %v", i, n, err)
					}
					w.Header().Set("ETag", fmt.Sprintf(`"etag-%d"`, i))
				case "POST":
					var got completion
					if err := xml.NewDecoder(r.Body).Decode(&got); err != nil || len(got.Parts) != 2 || got.Parts[1].ETag != `"etag-2"` {
						t.Errorf("parts %v: %v", got, err)
					}
					if name == "completion-error" {
						io.WriteString(w, "<Error><Code>InternalError</Code></Error>")
						return
					}
					complete.Store(true)
					io.WriteString(w, "<CompleteMultipartUploadResult/>")
				case "DELETE":
					aborted.Store(true)
				default:
					t.Errorf("unexpected %s", r.Method)
				}
			}))
			defer server.Close()
			s := New(server.URL, "bucket", "", "access", "secret", "region")
			expected, size := digest, int64(len(data))
			switch name {
			case "unknown":
				expected = ""
				size = -1
			case "bad-hash":
				expected = strings.Repeat("0", 64)
			case "bad-size":
				size++
			}
			key, sum, n, err := s.PutDownload(t.Context(), bytes.NewReader(data), size, expected)
			ok := name == "known" || name == "unknown"
			if (err == nil) != ok || aborted.Load() == ok || complete.Load() != ok {
				t.Fatalf("complete=%v abort=%v err=%v", complete.Load(), aborted.Load(), err)
			}
			if ok && (sum != digest || n != int64(len(data)) || name == "known" && key != "blob-"+digest || name == "unknown" && !strings.HasPrefix(key, "stream-")) {
				t.Fatal(key, sum, n)
			}
		})
	}
}

func TestUploadOverlapsNextRead(t *testing.T) {
	readNext := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		switch {
		case q.Has("uploads"):
			io.WriteString(w, "<Result><UploadId>id</UploadId></Result>")
		case r.Method == "PUT":
			io.Copy(io.Discard, r.Body)
			if q.Get("partNumber") == "1" {
				select {
				case <-readNext:
				case <-time.After(2 * time.Second):
					t.Error("reading blocked by first upload")
				}
			}
			w.Header().Set("ETag", "part")
		case r.Method == "POST":
			io.WriteString(w, "<CompleteMultipartUploadResult/>")
		default:
			t.Errorf("unexpected %s", r.Method)
		}
	}))
	defer server.Close()
	reader, writer := io.Pipe()
	defer reader.Close()
	go func() {
		defer writer.Close()
		if _, err := writer.Write(make([]byte, partSize+1)); err == nil {
			close(readNext)
		}
	}()
	s := New(server.URL, "bucket", "", "access", "secret", "region")
	if _, _, _, err := s.PutDownload(t.Context(), reader, partSize+1, ""); err != nil {
		t.Fatal(err)
	}
}

func TestCheckedSmallDownloadSkipsHead(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "PUT" {
			t.Errorf("unexpected %s", r.Method)
		}
		io.Copy(io.Discard, r.Body)
	}))
	defer server.Close()
	s := New(server.URL, "bucket", "", "access", "secret", "region")
	if _, _, _, err := s.PutDownloadUnchecked(t.Context(), strings.NewReader("abc"), 3, fmt.Sprintf("%x", sha256.Sum256([]byte("abc")))); err != nil {
		t.Fatal(err)
	}
}

type earlyResponse struct{ body io.ReadCloser }

func (e *earlyResponse) RoundTrip(req *http.Request) (*http.Response, error) {
	e.body = req.Body
	return &http.Response{StatusCode: 503, Body: http.NoBody, Header: http.Header{}}, nil
}

func TestEarlyResponseDetachesBody(t *testing.T) {
	transport := new(earlyResponse)
	s := New("https://store.invalid", "bucket", "", "id", "secret", "region")
	s.HTTP = &http.Client{Transport: transport}
	buf := []byte("original")
	if _, err := s.multipart(t.Context(), "PUT", "key", nil, buf, nil); err == nil {
		t.Fatal("expected failure")
	}
	defer transport.body.Close()
	copy(buf, "replaced")
	if data, err := io.ReadAll(transport.body); err != nil || len(data) != 0 {
		t.Fatalf("transport retained %q: %v", data, err)
	}
}
