package proxyhub

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

func TestHFDownloadHTTP(t *testing.T) {
	if _, err := exec.LookPath("hf"); err != nil {
		t.Skip("requires hf CLI")
	}
	var offline atomic.Bool
	rev := strings.Repeat("a", 40)
	s := downloadsForTest(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if offline.Load() {
			w.WriteHeader(503)
			return
		}
		switch {
		case strings.HasPrefix(r.URL.Path, "/api/models/org/m/revision/"):
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprintf(w, `{"id":"org/m","sha":"%s","siblings":[{"rfilename":"model.bin"}]}`, rev)
		case strings.Contains(r.URL.Path, "/resolve/"):
			w.Header().Set("X-Repo-Commit", rev)
			w.Header().Set("X-Linked-Size", fmt.Sprint(len(payload)))
			w.Header().Set("X-Xet-Hash", strings.Repeat("b", 64))
			w.Header().Set("ETag", fmt.Sprintf("%q", oid))
			if r.Method == "GET" {
				io.WriteString(w, payload)
			}
		default:
			http.NotFound(w, r)
		}
	}))
	s.downloads.store = testBucket(t)
	ts := httptest.NewServer(s)
	defer ts.Close()
	for _, down := range []bool{false, true} {
		offline.Store(down)
		dir := t.TempDir()
		cmd := exec.Command("hf", "download", "org/m", "--local-dir", dir)
		cmd.Env = append([]string{"PATH=" + os.Getenv("PATH"), "HOME=" + dir}, "HF_HOME="+t.TempDir(), "HF_ENDPOINT="+ts.URL, "HF_TOKEN=", "HF_HUB_DISABLE_XET=1", "HF_HUB_DISABLE_TELEMETRY=1", "HF_HUB_DISABLE_IMPLICIT_TOKEN=1")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("offline=%v: %v %s", down, err, out)
		}
		b, err := os.ReadFile(filepath.Join(dir, "model.bin"))
		if err != nil || string(b) != payload {
			t.Fatalf("offline=%v: %v %q %s", down, err, b, out)
		}
	}
}
